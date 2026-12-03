package validation

import (
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// canarySpec builds a spec with a single engine-component canary group carrying
// the given steps (v2 spec.rollout.groups[].canary).
func canarySpec(steps ...v1beta1.RolloutGroupStep) *v1beta1.InferenceServiceSpec {
	mode := constants.OMENative
	return &v1beta1.InferenceServiceSpec{
		DeploymentMode: &mode,
		Engine:         &v1beta1.EngineSpec{},
		Rollout: &v1beta1.RolloutSpec{
			Groups: []v1beta1.RolloutGroup{
				{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					Canary:     &v1beta1.GroupCanary{Steps: steps},
				},
			},
		},
	}
}

// canarySpecMode builds a canary spec with an engine component at the given
// deployment mode, for the OMENative-gate tests.
func canarySpecMode(mode constants.DeploymentModeType, steps ...v1beta1.RolloutGroupStep) *v1beta1.InferenceServiceSpec {
	s := canarySpec(steps...)
	s.DeploymentMode = &mode
	s.Engine = &v1beta1.EngineSpec{}
	return s
}

func TestValidateCanary_OK(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("10%"), Traffic: 10},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("valid canary rejected: %v", err)
	}
}

func TestValidateCanary_Empty(t *testing.T) {
	if err := ValidateCanary(canarySpec()); err == nil {
		t.Fatal("empty steps must be rejected")
	}
}

func TestValidateCanary_FinalWeightNot100(t *testing.T) {
	spec := canarySpec(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 50})
	if err := ValidateCanary(spec); err == nil {
		t.Fatal("final step traffic must be 100")
	}
}

func TestValidateCanary_TrafficToZeroCapacity(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromInt(0), Traffic: 10},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err == nil {
		t.Fatal("traffic>0 with zero Capacity must be rejected")
	}
}

func TestValidateCanary_TrafficToZeroPercentCapacity(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("0%"), Traffic: 10},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err == nil {
		t.Fatal(`traffic>0 with "0%" Capacity must be rejected`)
	}
}

// TestParseCanaryCapacity_EveryStringForm_RejectsWhatResolvesToZero covers the strict parser: the runtime int/percent
// resolver maps anything unparsable to zero, so the parser must reject every
// form the resolver would drop and accept exactly the forms it resolves.
func TestParseCanaryCapacity_EveryStringForm_RejectsWhatResolvesToZero(t *testing.T) {
	cases := []struct {
		name      string
		in        intstr.IntOrString
		value     int
		isPercent bool
		wantErr   bool
	}{
		{name: "int zero", in: intstr.FromInt(0), value: 0},
		{name: "int positive", in: intstr.FromInt(3), value: 3},
		{name: "int negative", in: intstr.FromInt(-1), wantErr: true},
		{name: "percent zero", in: intstr.FromString("0%"), value: 0, isPercent: true},
		{name: "percent mid", in: intstr.FromString("50%"), value: 50, isPercent: true},
		{name: "percent full", in: intstr.FromString("100%"), value: 100, isPercent: true},
		{name: "percent explicit plus sign", in: intstr.FromString("+10%"), value: 10, isPercent: true},
		{name: "malformed word", in: intstr.FromString("abc"), wantErr: true},
		{name: "empty string", in: intstr.FromString(""), wantErr: true},
		{name: "bare percent sign", in: intstr.FromString("%"), wantErr: true},
		{name: "non-numeric percent", in: intstr.FromString("abc%"), wantErr: true},
		{name: "negative percent", in: intstr.FromString("-10%"), wantErr: true},
		{name: "percent above 100", in: intstr.FromString("150%"), wantErr: true},
		{name: "inner whitespace", in: intstr.FromString("10 %"), wantErr: true},
		{name: "quoted absolute count", in: intstr.FromString("3"), wantErr: true},
		{name: "fractional percent", in: intstr.FromString("10.5%"), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value, isPercent, err := parseCanaryCapacity(tc.in)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseCanaryCapacity(%v) = (%d, %v, nil), want error", tc.in, value, isPercent)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseCanaryCapacity(%v): unexpected error: %v", tc.in, err)
			}
			if value != tc.value || isPercent != tc.isPercent {
				t.Fatalf("parseCanaryCapacity(%v) = (%d, %v), want (%d, %v)", tc.in, value, isPercent, tc.value, tc.isPercent)
			}
		})
	}
}

// TestValidateCanary_CapacityStrictlyParsed: capacities the runtime resolver
// would silently map to zero (or that are semantically out of range) are
// rejected at admission, with the exact steps[i].capacity field path.
func TestValidateCanary_CapacityStrictlyParsed(t *testing.T) {
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	cases := []struct {
		name     string
		capacity intstr.IntOrString
	}{
		{name: "malformed string", capacity: intstr.FromString("abc")},
		{name: "negative integer", capacity: intstr.FromInt(-1)},
		{name: "negative percent", capacity: intstr.FromString("-10%")},
		{name: "percent above 100", capacity: intstr.FromString("150%")},
		{name: "quoted absolute count", capacity: intstr.FromString("3")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := canarySpec(v1beta1.RolloutGroupStep{Capacity: tc.capacity, Traffic: 10}, final)
			err := ValidateCanary(spec)
			if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
				t.Fatalf("capacity %v must be rejected with %s, got: %v", tc.capacity, ReasonCanaryInvalid, err)
			}
			if !strings.Contains(err.Error(), "spec.rollout.groups[0].canary.steps[0].capacity") {
				t.Fatalf("error must carry the exact field path, got: %v", err)
			}
		})
	}
}

// TestValidateCanary_MalformedFinalCapacityRejected: a malformed final-step
// capacity slipping through would let the done sentinel run on a plan whose
// last declared capacity is unparsable.
func TestValidateCanary_MalformedFinalCapacityRejected(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("10%"), Traffic: 10},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("abc"), Traffic: 100},
	)
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), "spec.rollout.groups[0].canary.steps[1].capacity") {
		t.Fatalf("malformed final capacity must be rejected with its field path, got: %v", err)
	}
}

func TestValidateCanary_FinalPercentCapacityNot100(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("10%"), Traffic: 10},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 100},
	)
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), "spec.rollout.groups[0].canary.steps[1].capacity") {
		t.Fatalf("final percent capacity below 100%% must be rejected with its field path, got: %v", err)
	}
}

// TestValidateCanary_ValidPlansStayAccepted: every capacity form the runtime
// resolver handles today keeps admitting — absolute integer steps, an absolute
// final step (admission cannot compare it to desired replicas), and a zero
// capacity paired with zero traffic.
func TestValidateCanary_ValidPlansStayAccepted(t *testing.T) {
	cases := []struct {
		name  string
		steps []v1beta1.RolloutGroupStep
	}{
		{
			name: "percent steps",
			steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("25%"), Traffic: 10},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			},
		},
		{
			name: "absolute integer step",
			steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromInt(1), Traffic: 10},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			},
		},
		{
			name: "absolute final step",
			steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("50%"), Traffic: 50},
				{Capacity: intstr.FromInt(5), Traffic: 100},
			},
		},
		{
			name: "zero capacity with zero traffic",
			steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromInt(0), Traffic: 0},
				{Capacity: intstr.FromString("100%"), Traffic: 100},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateCanary(canarySpec(tc.steps...)); err != nil {
				t.Fatalf("valid plan rejected: %v", err)
			}
		})
	}
}

func TestValidateCanary_Unset(t *testing.T) {
	if err := ValidateCanary(&v1beta1.InferenceServiceSpec{}); err != nil {
		t.Fatalf("unset canary must pass: %v", err)
	}
	var nilSpec *v1beta1.InferenceServiceSpec
	if err := ValidateCanary(nilSpec); err != nil {
		t.Fatalf("nil spec must pass: %v", err)
	}
}

func TestValidateCanary_RequiresOMENative(t *testing.T) {
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	// Non-OMENative component → rejected.
	spec := canarySpecMode(constants.RawDeployment, final)
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryRequiresOMENative) {
		t.Fatalf("canary on RawDeployment must be rejected, got: %v", err)
	}
	// OMENative component → accepted.
	if err := ValidateCanary(canarySpecMode(constants.OMENative, final)); err != nil {
		t.Fatalf("canary on OMENative must pass: %v", err)
	}
	// Unset mode (empty) → rejected (canary needs explicit OMENative).
	if err := ValidateCanary(canarySpecMode("", final)); err == nil {
		t.Fatal("canary with unset deploymentMode must be rejected")
	}
}

func TestValidateCanary_DecreasingWeight(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("60%"), Traffic: 30},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err == nil {
		t.Fatal("decreasing traffic must be rejected")
	}
}

func TestValidateCanary_BarePauseUnderManualOK(t *testing.T) {
	// A bare pause (no duration) is a manual gate: "hold here for the promote
	// annotation." Valid.
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("bare pause (manual) must pass: %v", err)
	}
}

func TestValidateCanary_TimedStepOK(t *testing.T) {
	// A step with pause.duration and no analysis is a timed gate. Valid (the
	// old "duration-under-manual" rejection is gone — the gate is per-step now).
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Minute}}},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("timed step (pause.duration) must pass: %v", err)
	}
}

func goodAnalysis() *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: time.Minute},
		FailureLimit: 3,
		Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "rate(x[1m])", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
	}
}

// analysisCanary builds a canary whose single (final) step carries the given
// self-contained analysis.
func analysisCanary(step *v1beta1.RolloutAnalysis) *v1beta1.InferenceServiceSpec {
	return canarySpec(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: step})
}

func TestValidateCanary_AnalysisOK(t *testing.T) {
	if err := ValidateCanary(analysisCanary(goodAnalysis())); err != nil {
		t.Fatalf("valid analysis step rejected: %v", err)
	}
}

func TestValidateCanary_AnalysisIncompleteRejected(t *testing.T) {
	// interval + failureLimit set but no metrics — the step can never pass, rejected.
	spec := analysisCanary(&v1beta1.RolloutAnalysis{Interval: metav1.Duration{Duration: time.Minute}, FailureLimit: 1})
	if err := ValidateCanary(spec); err == nil || !strings.Contains(err.Error(), ReasonAnalysisInvalid) {
		t.Fatalf("analysis step with no metrics must be rejected, got %v", err)
	}
}

func TestValidateCanary_AnalysisBadThreshold(t *testing.T) {
	a := goodAnalysis()
	a.Metrics[0].Threshold = "notanumber"
	if err := ValidateCanary(analysisCanary(a)); err == nil || !strings.Contains(err.Error(), ReasonAnalysisInvalid) {
		t.Fatalf("non-numeric threshold must be rejected, got %v", err)
	}
}

func TestValidateCanary_MultipleCanaryGroupsRejected(t *testing.T) {
	// The canary engine drives exactly one canary group (GetCanaryGroup returns
	// the first); a second canary group would be executed by neither engine and
	// roll ungated. Until cross-group sequencing lands, admission rejects more
	// than one canary group rather than silently mis-executing the rest.
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	spec := &v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}}},
			{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}}},
		},
	}}
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonMultipleCanaryGroups) {
		t.Fatalf("multiple canary groups: got %v want error with %s", err, ReasonMultipleCanaryGroups)
	}
}

func TestValidateCanary_UndeclaredComponentRejected(t *testing.T) {
	// A canary group listing a Component not declared on the ISVC wedges at
	// runtime: primaryComponent picks it (router > engine > decoder) but it has no
	// spec/IR, so the step machine never advances while the real component is
	// pinned at the step partition. Reject at admission.
	mode := constants.OMENative
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	spec := &v1beta1.InferenceServiceSpec{
		DeploymentMode: &mode,
		Engine:         &v1beta1.EngineSpec{}, // router is NOT declared
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
			{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.RouterComponent}, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}}},
		}},
	}
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
		t.Fatalf("undeclared canary component: got %v want error with %s", err, ReasonCanaryInvalid)
	}
}

func TestValidateCanary_InvalidComponentRejected(t *testing.T) {
	mode := constants.OMENative
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	spec := &v1beta1.InferenceServiceSpec{
		DeploymentMode: &mode,
		Engine:         &v1beta1.EngineSpec{},
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
			{Components: []v1beta1.ComponentType{"frontend"}, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}}},
		}},
	}
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
		t.Fatalf("invalid canary component name: got %v want error with %s", err, ReasonCanaryInvalid)
	}
}

// TestValidateCanary_EntrypointRequired: a canary group must contain the ISVC's
// entrypoint of every unit it covers: the router for the router unit, the engine
// for the engine unit. A group that stages a secondary without its unit entrypoint
// has no Component carrying the roll. An engine unit on a router-fronted ISVC is
// legal — the router discovers engine endpoints by label selector with no revision
// term, so a capacity step moves roughly that fraction of real requests.
func TestValidateCanary_UnitEntrypointRequired(t *testing.T) {
	mode := constants.OMENative
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	build := func(groupComps ...v1beta1.ComponentType) *v1beta1.InferenceServiceSpec {
		return &v1beta1.InferenceServiceSpec{
			DeploymentMode: &mode,
			Engine:         &v1beta1.EngineSpec{},
			Decoder:        &v1beta1.DecoderSpec{},
			Router:         &v1beta1.RouterSpec{}, // router-fronted → entrypoint is the router
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
				{Components: groupComps, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}}},
			}},
		}
	}
	// The engine unit alone, on a router-fronted ISVC, is a complete unit.
	if err := ValidateCanary(build(v1beta1.EngineComponent, v1beta1.DecoderComponent)); err != nil {
		t.Fatalf("engine unit on a router-fronted isvc must pass: %v", err)
	}
	// Both units in one group stays valid.
	if err := ValidateCanary(build(v1beta1.RouterComponent, v1beta1.EngineComponent, v1beta1.DecoderComponent)); err != nil {
		t.Fatalf("canary group spanning both units must pass: %v", err)
	}
	// A secondary without its unit entrypoint has nothing driving the roll.
	err := ValidateCanary(build(v1beta1.RouterComponent, v1beta1.DecoderComponent))
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
		t.Fatalf("decoder without the engine entrypoint must be rejected, got: %v", err)
	}
	// The decoder alone is the same shape: no Component in the group drives the roll.
	err = ValidateCanary(build(v1beta1.DecoderComponent))
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
		t.Fatalf("decoder alone without the engine entrypoint must be rejected, got: %v", err)
	}
}

// A canary readyTimeout of 0s would never bound the capacity wait; the plan
// refuses it naming the field, and a positive one passes.
func TestValidateCanary_ReadyTimeoutMustBePositive(t *testing.T) {
	spec := canarySpec(
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 20 * time.Second}}},
		v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100},
	)
	spec.Rollout.Groups[0].Canary.ReadyTimeout = &metav1.Duration{}
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) || !strings.Contains(err.Error(), "readyTimeout") {
		t.Fatalf("a readyTimeout of 0s must be rejected naming the field with %s, got: %v", ReasonCanaryInvalid, err)
	}
	spec.Rollout.Groups[0].Canary.ReadyTimeout = &metav1.Duration{Duration: 10 * time.Minute}
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("a positive readyTimeout must pass: %v", err)
	}
}

// An analysis interval of 0s is a step that could never sample; refused
// naming the field.
func TestValidateCanary_AnalysisNonPositiveIntervalRejected(t *testing.T) {
	a := goodAnalysis()
	a.Interval = metav1.Duration{}
	err := ValidateCanary(analysisCanary(a))
	if err == nil || !strings.Contains(err.Error(), ReasonAnalysisInvalid) || !strings.Contains(err.Error(), "interval") {
		t.Fatalf("an analysis interval of 0s must be rejected naming the field with %s, got: %v", ReasonAnalysisInvalid, err)
	}
}

// TestValidateCanary_MaintainRatioRejected: the canary engine never reads
// MaintainRatio, so setting it on a canary group is a silent no-op (no ratio
// guard during the roll). Admission rejects it rather than mislead the operator.
func TestValidateCanary_MaintainRatioRejected(t *testing.T) {
	mode := constants.OMENative
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	spec := &v1beta1.InferenceServiceSpec{
		DeploymentMode: &mode,
		Engine:         &v1beta1.EngineSpec{}, // engine-fronted → entrypoint engine is in-group
		Decoder:        &v1beta1.DecoderSpec{},
		Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{
			{
				Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
				MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(5))},
				Canary:        &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}},
			},
		}},
	}
	if err := ValidateCanary(spec); err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
		t.Fatalf("maintainRatio on a canary group must be rejected, got: %v", err)
	}
}

// canaryUnitSpec builds an OMENative spec with the requested Components
// declared, and the given canary groups.
func canaryUnitSpec(withRouter, withDecoder bool, groups ...[]v1beta1.ComponentType) *v1beta1.InferenceServiceSpec {
	mode := constants.OMENative
	final := v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
	spec := &v1beta1.InferenceServiceSpec{DeploymentMode: &mode, Engine: &v1beta1.EngineSpec{}}
	if withRouter {
		spec.Router = &v1beta1.RouterSpec{}
	}
	if withDecoder {
		spec.Decoder = &v1beta1.DecoderSpec{}
	}
	var gs []v1beta1.RolloutGroup
	for _, comps := range groups {
		gs = append(gs, v1beta1.RolloutGroup{
			Components: comps,
			Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{final}},
		})
	}
	spec.Rollout = &v1beta1.RolloutSpec{Groups: gs}
	return spec
}

// Independent units may each carry a canary run: a router run and an engine run
// own disjoint Components, so neither can contend for the other's revision,
// step counter or traffic entry.
func TestValidateCanary_TwoUnitsEachGetARun(t *testing.T) {
	spec := canaryUnitSpec(true, false,
		[]v1beta1.ComponentType{v1beta1.RouterComponent},
		[]v1beta1.ComponentType{v1beta1.EngineComponent},
	)
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("one canary run per unit must be accepted: %v", err)
	}
}

func TestCanaryPairingRefusalNamesTheSecondGroup(test *testing.T) {
	service := canaryUnitSpec(true, true,
		[]v1beta1.ComponentType{v1beta1.RouterComponent},
		[]v1beta1.ComponentType{v1beta1.EngineComponent},
	)
	const want = "spec.rollout.groups[1]: this InferenceService declares both engine and decoder, so a canary group naming either must name both — they roll as one unit (CanaryInvalid)"
	if refusal := ValidateCanary(service); refusal == nil || refusal.Error() != want {
		test.Fatalf("engine in the second group: got %v, want %s", refusal, want)
	}
}

// Two runs driving one unit would contend for its revision and traffic entry.
func TestValidateCanary_SameUnitTwiceRejected(t *testing.T) {
	spec := canaryUnitSpec(true, true,
		[]v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		[]v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.DecoderComponent},
	)
	err := ValidateCanary(spec)
	if err == nil || !strings.Contains(err.Error(), ReasonMultipleCanaryGroups) {
		t.Fatalf("two canary runs on the engine unit must be rejected, got: %v", err)
	}
}

// An engine-only canary on a router-fronted ISVC is legal: the router discovers
// engine endpoints by label selector with no revision term, so a capacity step
// moves roughly that fraction of real requests even though the engine is not
// the external entrypoint.
func TestValidateCanary_EngineUnitBehindRouterAccepted(t *testing.T) {
	spec := canaryUnitSpec(true, false, []v1beta1.ComponentType{v1beta1.EngineComponent})
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("engine-only canary behind a router must be accepted: %v", err)
	}
}

func TestCanaryPairingRefusalNamesTheDeclaredEncoder(test *testing.T) {
	service := canaryUnitSpec(false, false, []v1beta1.ComponentType{v1beta1.EngineComponent})
	service.Encoder = &v1beta1.EncoderSpec{}
	const want = "spec.rollout.groups[0]: this InferenceService declares both engine and encoder, so a canary group naming either must name both — they roll as one unit (CanaryInvalid)"
	if refusal := ValidateCanary(service); refusal == nil || refusal.Error() != want {
		test.Fatalf("engine and encoder service: got %v, want %s", refusal, want)
	}
}

// Splitting a declared P/D pair across a canary boundary can leave a
// new-protocol prefill with no pairable decode, which fails requests outright.
func TestValidateCanary_SplitPDPairRejected(t *testing.T) {
	for _, comps := range [][]v1beta1.ComponentType{
		{v1beta1.EngineComponent},
		{v1beta1.RouterComponent, v1beta1.EngineComponent},
	} {
		spec := canaryUnitSpec(true, true, comps)
		err := ValidateCanary(spec)
		if err == nil || !strings.Contains(err.Error(), ReasonCanaryInvalid) {
			t.Errorf("%v on a pd isvc must be rejected, got: %v", comps, err)
		}
	}
}

func TestCanaryGroupRejectsOneOfThreePairingRoles(test *testing.T) {
	service := canaryUnitSpec(false, true, []v1beta1.ComponentType{v1beta1.EngineComponent})
	service.Encoder = &v1beta1.EncoderSpec{}
	const want = "spec.rollout.groups[0]: this InferenceService declares engine, decoder and encoder, so a canary group naming any of them must name all of them — they roll as one unit (CanaryInvalid)"
	if refusal := ValidateCanary(service); refusal == nil || refusal.Error() != want {
		test.Fatalf("engine alone in a service with three pairing roles: got %v, want %s", refusal, want)
	}
}

// The single-group shape that spans both units keeps its current semantics.
func TestValidateCanary_BothUnitsInOneGroupStillValid(t *testing.T) {
	spec := canaryUnitSpec(true, true,
		[]v1beta1.ComponentType{v1beta1.RouterComponent, v1beta1.EngineComponent, v1beta1.DecoderComponent})
	if err := ValidateCanary(spec); err != nil {
		t.Fatalf("a group spanning both units must stay valid: %v", err)
	}
}

// declaredSet describes the service independently of the components its group names.
func declaredSet(components ...v1beta1.ComponentType) map[v1beta1.ComponentType]struct{} {
	declared := map[v1beta1.ComponentType]struct{}{}
	for _, component := range components {
		declared[component] = struct{}{}
	}
	return declared
}

// An operator sees the entrypoint refusal first when a group breaks both unit rules.
func TestValidateCanaryUnitsHoldsEveryRule(test *testing.T) {
	engine := v1beta1.EngineComponent
	decoder := v1beta1.DecoderComponent
	encoder := v1beta1.EncoderComponent
	router := v1beta1.RouterComponent
	const entrypoint = `spec.rollout.groups[%d]: a canary group covering the "engine" unit must include its entrypoint Component "engine" — that is what the step machine and traffic weight are driven through (CanaryInvalid)`
	const engineAndDecoder = `spec.rollout.groups[%d]: this InferenceService declares both engine and decoder, so a canary group naming either must name both — they roll as one unit (CanaryInvalid)`
	const engineDecoderAndEncoder = `spec.rollout.groups[%d]: this InferenceService declares engine, decoder and encoder, so a canary group naming any of them must name all of them — they roll as one unit (CanaryInvalid)`
	for _, example := range []struct {
		name       string
		groupIndex int
		components []v1beta1.ComponentType
		declared   map[v1beta1.ComponentType]struct{}
		want       string
	}{
		{name: "a group naming its unit entrypoint passes", groupIndex: 0,
			components: []v1beta1.ComponentType{engine}, declared: declaredSet(engine)},
		{name: "a router group passes with no pairing role declared", groupIndex: 0,
			components: []v1beta1.ComponentType{router}, declared: declaredSet(router)},
		{name: "a group naming every pairing role passes", groupIndex: 0,
			components: []v1beta1.ComponentType{engine, decoder}, declared: declaredSet(engine, decoder)},
		{name: "a group naming no pairing role passes", groupIndex: 0,
			components: []v1beta1.ComponentType{router}, declared: declaredSet(engine, decoder, router)},
		{name: "a group naming all three pairing roles passes", groupIndex: 0,
			components: []v1beta1.ComponentType{router, engine, decoder, encoder}, declared: declaredSet(engine, decoder, encoder, router)},
		{name: "a group with no components passes", groupIndex: 0,
			components: nil, declared: declaredSet(engine)},
		{name: "a decoder without the engine entrypoint is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{decoder}, declared: declaredSet(engine, decoder),
			want: entrypoint},
		{name: "an encoder without the engine entrypoint is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{encoder}, declared: declaredSet(engine, encoder),
			want: entrypoint},
		{name: "a router with a decoder but no engine is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{router, decoder}, declared: declaredSet(router, engine, decoder),
			want: entrypoint},
		{name: "the entrypoint refusal comes before the pairing refusal", groupIndex: 0,
			components: []v1beta1.ComponentType{decoder}, declared: declaredSet(engine, decoder, encoder),
			want: entrypoint},
		{name: "a group naming one of two pairing roles is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{engine}, declared: declaredSet(engine, decoder),
			want: engineAndDecoder},
		{name: "a router beside one of two pairing roles is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{router, engine}, declared: declaredSet(router, engine, decoder),
			want: engineAndDecoder},
		{name: "a group naming two of three pairing roles is refused", groupIndex: 0,
			components: []v1beta1.ComponentType{engine, decoder}, declared: declaredSet(engine, decoder, encoder),
			want: engineDecoderAndEncoder},
		{name: "the refusal names the group's index", groupIndex: 2,
			components: []v1beta1.ComponentType{decoder}, declared: declaredSet(engine, decoder),
			want: entrypoint},
	} {
		test.Run(example.name, func(test *testing.T) {
			group := &v1beta1.RolloutGroup{Components: example.components}
			refusal := validateCanaryUnits(example.groupIndex, group, example.declared)
			if example.want == "" {
				if refusal != nil {
					test.Fatalf("validateCanaryUnits(%v) = %v, want nil", example.components, refusal)
				}
				return
			}
			want := fmt.Sprintf(example.want, example.groupIndex)
			if refusal == nil || refusal.Error() != want {
				test.Fatalf("validateCanaryUnits(%v) = %v\nwant %s", example.components, refusal, want)
			}
		})
	}
}

// A canary plan specifies its traffic steps and analysis in order.

// planStep is one canary step of a plan under test.
func planStep(capacity intstr.IntOrString, traffic int32) v1beta1.RolloutGroupStep {
	return v1beta1.RolloutGroupStep{Capacity: capacity, Traffic: traffic}
}

// percentStep is a step with a percentage capacity.
func percentStep(capacity string, traffic int32) v1beta1.RolloutGroupStep {
	return planStep(intstr.FromString(capacity), traffic)
}

// finalStep is the last step every valid plan ends with.
func finalStep() v1beta1.RolloutGroupStep {
	return percentStep("100%", 100)
}

// planOf builds a canary plan from steps.
func planOf(steps ...v1beta1.RolloutGroupStep) *v1beta1.GroupCanary {
	return &v1beta1.GroupCanary{Steps: steps}
}

// planAnalysis is a complete metric-gated step body; edits make one rule fail.
func planAnalysis(edit func(*v1beta1.RolloutAnalysis)) *v1beta1.RolloutAnalysis {
	a := &v1beta1.RolloutAnalysis{
		Interval:     metav1.Duration{Duration: time.Minute},
		FailureLimit: 3,
		Metrics:      []v1beta1.AnalysisMetric{{Name: "errors", Query: "rate(errors[1m])", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
	}
	if edit != nil {
		edit(a)
	}
	return a
}

// TestValidateCanaryPlanRefusalsNameTheFieldAndTheRule holds the whole text of
// every refusal the plan body rules give, with the field path the caller
// passes in front.
func TestValidateCanaryPlanRefusalsNameTheFieldAndTheRule(t *testing.T) {
	for _, tt := range []struct {
		name string
		plan *v1beta1.GroupCanary
		want string
	}{
		{name: "no steps", plan: planOf(), want: "spec.canary.steps must not be empty (CanaryInvalid)"},
		{name: "a readyTimeout of zero", plan: func() *v1beta1.GroupCanary {
			p := planOf(finalStep())
			p.ReadyTimeout = &metav1.Duration{}
			return p
		}(), want: "spec.canary.readyTimeout must be > 0 when set (CanaryInvalid)"},
		{name: "a negative readyTimeout", plan: func() *v1beta1.GroupCanary {
			p := planOf(finalStep())
			p.ReadyTimeout = &metav1.Duration{Duration: -time.Second}
			return p
		}(), want: "spec.canary.readyTimeout must be > 0 when set (CanaryInvalid)"},
		{name: "a final step below full traffic", plan: planOf(percentStep("100%", 50)),
			want: "spec.canary final step traffic must be 100, got 50 (CanaryInvalid)"},
		{name: "a quoted count is not a percentage", plan: planOf(percentStep("3", 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "3" is not a percentage — use "<N>%" for a fraction of desired replicas, or an unquoted integer for an absolute count (CanaryInvalid)`},
		{name: "a percentage that is not a number", plan: planOf(percentStep("ten%", 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "ten%" is not a valid percentage — use "<N>%" with integer N in [0,100] (CanaryInvalid)`},
		{name: "a negative percentage", plan: planOf(percentStep("-10%", 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "-10%" must not be negative (CanaryInvalid)`},
		{name: "a percentage above 100", plan: planOf(percentStep("150%", 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "150%" must not exceed 100% (capacity is a fraction of desired replicas) (CanaryInvalid)`},
		{name: "a negative count", plan: planOf(planStep(intstr.FromInt(-1), 10), finalStep()),
			want: "spec.canary.steps[0].capacity: capacity -1 must not be negative (CanaryInvalid)"},
		{name: "traffic above 100", plan: planOf(percentStep("50%", 101), finalStep()),
			want: "spec.canary.steps[0].traffic: traffic 101 must be in [0,100] (CanaryInvalid)"},
		{name: "negative traffic", plan: planOf(percentStep("50%", -1), finalStep()),
			want: "spec.canary.steps[0].traffic: traffic -1 must be in [0,100] (CanaryInvalid)"},
		{name: "traffic that falls", plan: planOf(percentStep("50%", 50), percentStep("60%", 30), finalStep()),
			want: "spec.canary.steps[1].traffic: traffic 30 must be >= the previous step's 50 (canary weights are non-decreasing) (CanaryInvalid)"},
		{name: "traffic to a zero count", plan: planOf(planStep(intstr.FromInt(0), 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "0" resolves to zero new capacity but traffic is 10 — a step cannot send traffic to zero capacity (CanaryInvalid)`},
		{name: "traffic to zero percent", plan: planOf(percentStep("0%", 10), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "0%" resolves to zero new capacity but traffic is 10 — a step cannot send traffic to zero capacity (CanaryInvalid)`},
		{name: "a final percentage below 100", plan: planOf(percentStep("10%", 10), percentStep("50%", 100)),
			want: `spec.canary.steps[1].capacity: final step capacity must be 100% (rollout completes at full capacity), got "50%" (CanaryInvalid)`},
		{name: "an analysis interval of zero", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Interval = metav1.Duration{} })}),
			want: "spec.canary.steps[0].analysis: interval must be > 0 (AnalysisInvalid)"},
		{name: "an analysis failure limit of zero", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.FailureLimit = 0 })}),
			want: "spec.canary.steps[0].analysis: failureLimit must be >= 1 (AnalysisInvalid)"},
		{name: "an analysis without metrics", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics = nil })}),
			want: "spec.canary.steps[0].analysis: at least one metric is required (AnalysisInvalid)"},
		{name: "a metric without a name", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Name = "" })}),
			want: "spec.canary.steps[0].analysis.metrics[0].name must not be empty (AnalysisInvalid)"},
		{name: "two metrics with one name", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics = append(a.Metrics, a.Metrics[0]) })}),
			want: `spec.canary.steps[0].analysis.metrics[1]: duplicate metric name "errors" (AnalysisInvalid)`},
		{name: "a metric with a blank query", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Query = "  " })}),
			want: `spec.canary.steps[0].analysis.metrics[0] ("errors"): query must not be empty (AnalysisInvalid)`},
		{name: "a metric whose threshold is not a number", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Threshold = "five" })}),
			want: `spec.canary.steps[0].analysis.metrics[0] ("errors"): threshold "five" must be numeric (AnalysisInvalid)`},
		{name: "a metric with an unknown operator", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Operator = "EQ" })}),
			want: `spec.canary.steps[0].analysis.metrics[0] ("errors"): operator "EQ" must be one of LT/LTE/GT/GTE (AnalysisInvalid)`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCanaryPlan("spec.canary", tt.plan)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("ValidateCanaryPlan = %v\nwant %s", err, tt.want)
			}
		})
	}
}

// TestValidateCanaryPlanChecksTheRulesInOrder gives a plan two faults at once
// and holds which refusal the operator reads: the whole plan's rules first
// (steps, every analysis, readyTimeout, the final traffic), then step by step
// the capacity form, the traffic range, the traffic order, traffic to zero
// capacity, and last the final percentage.
func TestValidateCanaryPlanChecksTheRulesInOrder(t *testing.T) {
	badInterval := planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Interval = metav1.Duration{} })
	withTimeout := func(p *v1beta1.GroupCanary) *v1beta1.GroupCanary {
		p.ReadyTimeout = &metav1.Duration{}
		return p
	}
	for _, tt := range []struct {
		name string
		plan *v1beta1.GroupCanary
		want string
	}{
		{name: "no steps before the readyTimeout", plan: withTimeout(planOf()), want: "spec.canary.steps must not be empty (CanaryInvalid)"},
		{name: "a later step's analysis before the readyTimeout",
			plan: withTimeout(planOf(percentStep("10%", 10), v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: badInterval})),
			want: "spec.canary.steps[1].analysis: interval must be > 0 (AnalysisInvalid)"},
		{name: "a later step's analysis before an earlier step's capacity",
			plan: planOf(percentStep("abc", 10), v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: badInterval}),
			want: "spec.canary.steps[1].analysis: interval must be > 0 (AnalysisInvalid)"},
		{name: "the readyTimeout before the final traffic", plan: withTimeout(planOf(percentStep("100%", 50))),
			want: "spec.canary.readyTimeout must be > 0 when set (CanaryInvalid)"},
		{name: "the final traffic before an earlier step's capacity", plan: planOf(percentStep("abc", 10), percentStep("100%", 50)),
			want: "spec.canary final step traffic must be 100, got 50 (CanaryInvalid)"},
		{name: "the capacity form before the traffic range", plan: planOf(percentStep("abc", 101), finalStep()),
			want: `spec.canary.steps[0].capacity: capacity "abc" is not a percentage — use "<N>%" for a fraction of desired replicas, or an unquoted integer for an absolute count (CanaryInvalid)`},
		{name: "the traffic range before the traffic order", plan: planOf(percentStep("50%", 50), percentStep("60%", -1), finalStep()),
			want: "spec.canary.steps[1].traffic: traffic -1 must be in [0,100] (CanaryInvalid)"},
		{name: "the traffic order before traffic to zero capacity", plan: planOf(percentStep("50%", 50), percentStep("0%", 30), finalStep()),
			want: "spec.canary.steps[1].traffic: traffic 30 must be >= the previous step's 50 (canary weights are non-decreasing) (CanaryInvalid)"},
		{name: "traffic to zero capacity before the final percentage", plan: planOf(percentStep("10%", 10), percentStep("0%", 100)),
			want: `spec.canary.steps[1].capacity: capacity "0%" resolves to zero new capacity but traffic is 100 — a step cannot send traffic to zero capacity (CanaryInvalid)`},
		{name: "an earlier step before a later one", plan: planOf(percentStep("50%", 101), percentStep("abc", 100)),
			want: "spec.canary.steps[0].traffic: traffic 101 must be in [0,100] (CanaryInvalid)"},
		{name: "the interval before the failure limit",
			plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Interval, a.FailureLimit = metav1.Duration{}, 0 })}),
			want: "spec.canary.steps[0].analysis: interval must be > 0 (AnalysisInvalid)"},
		{name: "the failure limit before the metrics",
			plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.FailureLimit, a.Metrics = 0, nil })}),
			want: "spec.canary.steps[0].analysis: failureLimit must be >= 1 (AnalysisInvalid)"},
		{name: "a metric's name before its query",
			plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Name, a.Metrics[0].Query = "", "" })}),
			want: "spec.canary.steps[0].analysis.metrics[0].name must not be empty (AnalysisInvalid)"},
		{name: "a metric's query before its threshold",
			plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Query, a.Metrics[0].Threshold = "", "x" })}),
			want: `spec.canary.steps[0].analysis.metrics[0] ("errors"): query must not be empty (AnalysisInvalid)`},
		{name: "a metric's threshold before its operator",
			plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) { a.Metrics[0].Threshold, a.Metrics[0].Operator = "x", "EQ" })}),
			want: `spec.canary.steps[0].analysis.metrics[0] ("errors"): threshold "x" must be numeric (AnalysisInvalid)`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCanaryPlan("spec.canary", tt.plan)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("ValidateCanaryPlan = %v\nwant %s", err, tt.want)
			}
		})
	}
}

// TestValidateCanaryPlanAcceptsTheFormsTheResolverReads holds the plans that
// pass: percentages, counts, a count as the final step, zero capacity with
// zero traffic, equal traffic on consecutive steps, a positive readyTimeout
// and an analysis with each comparison operator.
func TestValidateCanaryPlanAcceptsTheFormsTheResolverReads(t *testing.T) {
	for _, tt := range []struct {
		name string
		plan *v1beta1.GroupCanary
	}{
		{name: "one full step", plan: planOf(finalStep())},
		{name: "percentages", plan: planOf(percentStep("25%", 10), percentStep("50%", 50), finalStep())},
		{name: "counts", plan: planOf(planStep(intstr.FromInt(1), 10), planStep(intstr.FromInt(5), 50), finalStep())},
		{name: "a count as the final step", plan: planOf(percentStep("50%", 50), planStep(intstr.FromInt(5), 100))},
		{name: "a count above 100 as the final step", plan: planOf(percentStep("50%", 50), planStep(intstr.FromInt(150), 100))},
		{name: "zero capacity with zero traffic", plan: planOf(planStep(intstr.FromInt(0), 0), percentStep("0%", 0), finalStep())},
		{name: "equal traffic on consecutive steps", plan: planOf(percentStep("10%", 10), percentStep("20%", 10), finalStep())},
		{name: "a positive readyTimeout", plan: func() *v1beta1.GroupCanary {
			p := planOf(finalStep())
			p.ReadyTimeout = &metav1.Duration{Duration: time.Nanosecond}
			return p
		}()},
		{name: "an analysis with every operator", plan: planOf(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100,
			Analysis: planAnalysis(func(a *v1beta1.RolloutAnalysis) {
				a.FailureLimit = 1
				a.Metrics = []v1beta1.AnalysisMetric{
					{Name: "lt", Query: "q", Operator: v1beta1.ComparisonLT, Threshold: "1"},
					{Name: "lte", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "-1.5"},
					{Name: "gt", Query: "q", Operator: v1beta1.ComparisonGT, Threshold: "1e3"},
					{Name: "gte", Query: "q", Operator: v1beta1.ComparisonGTE, Threshold: "0"},
				}
			})})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateCanaryPlan("spec.canary", tt.plan); err != nil {
				t.Fatalf("ValidateCanaryPlan = %v, want nil", err)
			}
		})
	}
}

// TestValidateCanaryPlanRefusalsOpenWithTheCallersPath holds that the path the
// caller passes opens every refusal, including the composed form the run open
// uses and an empty path.
func TestValidateCanaryPlanRefusalsOpenWithTheCallersPath(t *testing.T) {
	for _, tt := range []struct {
		where string
		plan  *v1beta1.GroupCanary
		want  string
	}{
		{where: "spec.rollout.groups[2].canary", plan: planOf(percentStep("10%", 10), percentStep("50%", 100)),
			want: `spec.rollout.groups[2].canary.steps[1].capacity: final step capacity must be 100% (rollout completes at full capacity), got "50%" (CanaryInvalid)`},
		{where: "groups[0].canary (composed)", plan: planOf(percentStep("100%", 60)),
			want: "groups[0].canary (composed) final step traffic must be 100, got 60 (CanaryInvalid)"},
		{where: "", plan: planOf(), want: ".steps must not be empty (CanaryInvalid)"},
	} {
		t.Run(tt.where, func(t *testing.T) {
			err := ValidateCanaryPlan(tt.where, tt.plan)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("ValidateCanaryPlan = %v\nwant %s", err, tt.want)
			}
		})
	}
}

// A canary group over the referenced engine and decoder is admitted; one that
// names a role the service does not reference is refused.
func TestValidateCanary_ReadsReferencedRolesAsDeclared(t *testing.T) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
	if err := ValidateCanary(referencedPairSpec(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: steps},
	})); err != nil {
		t.Fatalf("a canary over the referenced engine and decoder must be admitted: %v", err)
	}
	err := ValidateCanary(referencedPairSpec(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent},
		Canary:     &v1beta1.GroupCanary{Steps: steps},
	}))
	if err == nil || !strings.Contains(err.Error(), "not declared on the InferenceService") {
		t.Fatalf("a canary over a role the service does not reference: got %v", err)
	}
}
