package validation

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestValidatePlacement_ModeAndAffinityShapes_RejectsWhatTheModeForbids(t *testing.T) {
	for _, tt := range []struct{ name, placement, wantError string }{
		{name: "local service", placement: `null`},
		{name: "unconstrained single", placement: `{"mode":"Single"}`},
		{name: "bounded replacement retries", placement: `{"mode":"Single","replacementTimeout":"5m"}`},
		{name: "one nanosecond is a valid replacement timeout", placement: `{"mode":"Single","replacementTimeout":"1ns"}`},
		{name: "zero replacement timeout", placement: `{"mode":"Single","replacementTimeout":"0s"}`, wantError: "replacementTimeout"},
		{name: "replacement timeout only for Single", placement: `{"mode":"All","replacementTimeout":"5m"}`, wantError: "replacementTimeout"},
		{name: "unconstrained all", placement: `{"mode":"All"}`},
		{name: "a split can request one replica", placement: `{"mode":"Split","split":{"replicas":1}}`},
		{name: "equal split", placement: `{"mode":"Split","split":{"replicas":6}}`},
		{name: "capacity split", placement: `{"mode":"SplitByCapacity","split":{"replicas":6,"maxPerCluster":{"default":4}},"maxSurge":1}`},
		{name: "weighted static", placement: `{"mode":"Split","clusterAffinity":[{"weights":{"default":{"min":3}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]}]}`},
		{name: "missing mode", placement: `{}`, wantError: "explicitly select"},
		{name: "unsupported mode", placement: `{"mode":"Unexpected"}`, wantError: "explicitly select"},
		{name: "empty affinity", placement: `{"mode":"Single","clusterAffinity":[]}`, wantError: "clusterAffinity"},
		{name: "null affinity", placement: `{"mode":"Single","clusterAffinity":null}`, wantError: "clusterAffinity"},
		{name: "empty term", placement: `{"mode":"Single","clusterAffinity":[{}]}`, wantError: "requirement"},
		{name: "weights forbidden in capacity mode", placement: `{"mode":"SplitByCapacity","clusterAffinity":[{"weights":{"default":{"min":1}},"matchExpressions":[{"key":"accelerator","operator":"Exists"}]}]}`, wantError: "weights"},
		{name: "unknown match field", placement: `{"mode":"Single","clusterAffinity":[{"matchFields":[{"key":"metadata.namespace","operator":"In","values":["team-a"]}]}]}`, wantError: "metadata.name"},
		{name: "split settings for single", placement: `{"mode":"Single","split":{}}`, wantError: "permitted only"},
		{name: "zero requested floor", placement: `{"mode":"Split","split":{"replicas":0}}`, wantError: "replicas"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var placement *v1beta1.PlacementSpec
			if err := json.Unmarshal([]byte(tt.placement), &placement); err != nil {
				t.Fatal(err)
			}
			if placement != nil {
				placement.Policy = v1beta1.PlacementPolicyClusterAffinity
			}
			err := ValidatePlacement(&v1beta1.InferenceServiceSpec{Placement: placement})
			if diff := cmp.Diff(tt.wantError == "", err == nil); diff != "" {
				t.Fatalf("error presence:\n%s\n%v", diff, err)
			}
			if err != nil && !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("want %q in %v", tt.wantError, err)
			}
		})
	}
}

func TestValidatePlacement_NilSpec_IsAdmitted(t *testing.T) {
	if err := ValidatePlacement(nil); err != nil {
		t.Fatalf("a nil spec is admitted, got %v", err)
	}
}

func TestValidatePlacement_ReportsPlacementErrorsInOrder(t *testing.T) {
	const sharedRatioSentence = "clusterAffinity weights are allowed only in Split and replace spec.placement.split; remove split"
	for _, testCase := range []struct {
		name, spec, want, exact string
	}{
		{name: "empty weights in Split are refused as an empty block", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]}]}}`, want: "weights must set at least one component"},
		{name: "empty weights outside Split are refused as misplaced", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Single","clusterAffinity":[{"weights":{},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]}]}}`, want: "weights is permitted only in Split mode"},
		{name: "a negative replacement timeout on Single is refused", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"-1s"}}`, exact: "spec.placement.replacementTimeout must be positive and is permitted only for Single"},
		{name: "a zero replacement timeout on All is refused", spec: `{"placement":{"policy":"ClusterAffinity","mode":"All","replacementTimeout":"0s"}}`, want: "replacementTimeout"},
		{name: "a split block on All is refused", spec: `{"placement":{"policy":"ClusterAffinity","mode":"All","split":{}}}`, exact: "spec.placement.split is permitted only for Split and SplitByCapacity"},
		{name: "a negative split replica count is refused", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":-2}}}`, exact: "spec.placement.split.replicas must be positive when specified"},
		{name: "an engine cap without an engine is rejected", spec: `{"decoder":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{"engine":60}}}}`, exact: "spec.placement.split.maxPerCluster.engine names a component the service does not declare"},
		{name: "a weight on the second term names its index", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":2}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]},{"weights":{"decoder":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-b"]}]}]}}`, exact: "spec.placement.clusterAffinity[1].weights.decoder names a component the service does not declare"},
		{name: "a zero router minimum is refused when Split divides the routers", spec: `{"engine":{},"router":{"minReplicas":0},"placement":{"policy":"ClusterAffinity","mode":"Split"}}`, want: "set a positive router.minReplicas"},
		{name: "weights in SplitByCapacity are refused with the shared sentence", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"SplitByCapacity","clusterAffinity":[{"weights":{"engine":{"min":2}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]}]}}`, exact: sharedRatioSentence},
		{name: "a bad policy is reported before a bad mode", spec: `{"placement":{"policy":"Legacy","mode":"Unexpected"}}`, want: "spec.placement.policy must be ClusterAffinity"},
		{name: "a bad mode is reported before misplaced weights", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Unexpected","split":{"replicas":2},"clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]}]}}`, exact: "spec.placement.mode must explicitly select Single, All, Split, or SplitByCapacity"},
		{name: "misplaced weights are reported before a missing requirement", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":2},"clusterAffinity":[{"weights":{"engine":{"min":1}}}]}}`, exact: sharedRatioSentence},
		{name: "a bad term is reported before a bad split replica count", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":0},"clusterAffinity":[{}]}}`, want: "term must contain"},
		{name: "a term failure keeps its path under spec.placement", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{}]}}`, exact: "spec.placement.clusterAffinity[0]: term must contain a label or field requirement"},
		{name: "a bad split replica count is reported before an undeclared ceiling", spec: `{"engine":{},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"replicas":0,"maxPerCluster":{"decoder":4}}}}`, want: "split.replicas must be positive"},
		{name: "a replacement timeout is reported before a split block on All", spec: `{"placement":{"policy":"ClusterAffinity","mode":"All","replacementTimeout":"5m","split":{}}}`, want: "replacementTimeout"},
		{name: "a bad term is reported before a zero timeout on Single", spec: `{"placement":{"policy":"ClusterAffinity","mode":"Single","replacementTimeout":"0s","clusterAffinity":[{}]}}`, want: "term must contain"},
		{name: "a decoder cap is reported before a zero router minimum", spec: `{"engine":{},"router":{"minReplicas":0},"placement":{"policy":"ClusterAffinity","mode":"Split","split":{"maxPerCluster":{"decoder":4}}}}`, exact: "spec.placement.split.maxPerCluster.decoder names a component the service does not declare"},
		{name: "an undeclared weight is reported before a missing router minimum", spec: `{"engine":{},"router":{},"placement":{"policy":"ClusterAffinity","mode":"Split","clusterAffinity":[{"weights":{"default":{"min":2}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-a"]}]},{"weights":{"decoder":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["member-b"]}]}]}}`, want: "weights.decoder names"},
		{name: "an undeclared router cap is reported before the Split-only router rule", spec: `{"engine":{},"decoder":{},"placement":{"policy":"ClusterAffinity","mode":"SplitByCapacity","split":{"maxPerCluster":{"router":4}}}}`, exact: "spec.placement.split.maxPerCluster.router names a component the service does not declare"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var spec v1beta1.InferenceServiceSpec
			if err := json.Unmarshal([]byte(testCase.spec), &spec); err != nil {
				t.Fatal(err)
			}
			err := ValidatePlacement(&spec)
			if err == nil {
				t.Fatalf("want a refusal, got none")
			}
			if testCase.exact != "" && err.Error() != testCase.exact {
				t.Fatalf("want %q, got %q", testCase.exact, err.Error())
			}
			if testCase.exact == "" && !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("want %q in %v", testCase.want, err)
			}
		})
	}
}

// A service that still applies the removed ComponentAffinity policy is refused
// with the policy named and the weights block pointed at, whether or not it
// already holds an accepted placement plan.
func TestValidatePlacementIntent_RemovedPolicy_NamesTheReplacement(t *testing.T) {
	const remedy = "the ComponentAffinity policy was removed, set each component's weight in the weights block of each clusterAffinity term"
	for _, tt := range []struct {
		name      string
		plan      *v1beta1.PlacementPlanStatus
		wantError string
	}{
		{name: "before any plan", wantError: "spec.placement.policy must be ClusterAffinity; " + remedy},
		{name: "with an accepted plan", plan: &v1beta1.PlacementPlanStatus{ID: "plan-1", Revision: 1}, wantError: "an accepted placement plan requires spec.placement.policy ClusterAffinity; " + remedy},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Engine:    &v1beta1.EngineSpec{},
					Placement: &v1beta1.PlacementSpec{Policy: "ComponentAffinity", Mode: v1beta1.PlacementModeSplit},
				},
				Status: v1beta1.InferenceServiceStatus{Placement: &v1beta1.PlacementStatus{Plan: tt.plan}},
			}
			err := ValidatePlacementIntent(source)
			if err == nil || err.Error() != tt.wantError {
				t.Fatalf("want %q, got %v", tt.wantError, err)
			}
			if tt.plan != nil && !errors.Is(err, ErrAcceptedPlanRequiresClusterAffinity) {
				t.Fatalf("the plan refusal is not the shared error value: %v", err)
			}
		})
	}
}

func TestValidatePlacementIntent_ObsoleteAnnotations_RejectsWithoutMutating(t *testing.T) {
	for _, tt := range []struct {
		name        string
		annotations map[string]string
		invalid     bool
	}{
		{name: "local service"},
		{name: "unrelated local metadata", annotations: map[string]string{"example.com/owner": "team-a"}},
		{name: "empty obsolete requirement", annotations: map[string]string{constants.AcceleratorRequirements: ""}, invalid: true},
		{name: "obsolete cluster selector", annotations: map[string]string{constants.ClusterSelector: "region=west"}, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: tt.annotations}}
			before := source.DeepCopy()
			err := ValidatePlacementIntent(source)
			if diff := cmp.Diff(tt.invalid, err != nil); diff != "" {
				t.Fatalf("%s\n%v", diff, err)
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// TestValidatePlacementModeUpdate_ModeChanges_RejectsEveryChangeNamingBothModes walks every ordered pair of the four
// modes and the absent block: a pair that keeps the effective mode is
// admitted whatever else changed, every other pair is refused with both
// values named.
func TestValidatePlacementModeUpdate_ModeChanges_RejectsEveryChangeNamingBothModes(t *testing.T) {
	modes := []v1beta1.PlacementMode{"", v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity}
	spec := func(mode v1beta1.PlacementMode, terms []v1beta1.ClusterAffinityTerm) *v1beta1.InferenceServiceSpec {
		if mode == "" {
			return &v1beta1.InferenceServiceSpec{}
		}
		return &v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity, Mode: mode, ClusterAffinity: terms}}
	}
	terms := []v1beta1.ClusterAffinityTerm{{MatchFields: []v1beta1.ClusterSelectorRequirement{{Key: "metadata.name", Operator: "In", Values: []string{"cluster-a"}}}}}
	word := func(mode v1beta1.PlacementMode) string {
		if mode == "" {
			return "unset (no spec.placement block)"
		}
		return string(mode)
	}
	for _, before := range modes {
		for _, after := range modes {
			t.Run(word(before)+" to "+word(after), func(t *testing.T) {
				// The affinity changes alongside, so the mode alone decides.
				err := ValidatePlacementModeUpdate(spec(before, nil), spec(after, terms))
				if before == after {
					if err != nil {
						t.Fatalf("the mode is kept, want no error, got %v", err)
					}
					return
				}
				if err == nil {
					t.Fatalf("the mode changes from %s to %s, want a refusal", word(before), word(after))
				}
				for _, want := range []string{"spec.placement.mode is fixed for the life of the service", "from " + word(before) + " to " + word(after), ReasonPlacementModeImmutable} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("want %q in %v", want, err)
					}
				}
			})
		}
	}
	t.Run("a block without a mode reads as no mode", func(t *testing.T) {
		if err := ValidatePlacementModeUpdate(&v1beta1.InferenceServiceSpec{Placement: &v1beta1.PlacementSpec{}}, &v1beta1.InferenceServiceSpec{}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestValidatePlacement_PreservesAffinityError(t *testing.T) {
	spec := &v1beta1.InferenceServiceSpec{
		Placement: &v1beta1.PlacementSpec{
			Policy:          v1beta1.PlacementPolicyClusterAffinity,
			Mode:            v1beta1.PlacementModeSplit,
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{{}},
		},
	}
	const want = "clusterAffinity[0]: term must contain a label or field requirement"
	if cause := errors.Unwrap(ValidatePlacement(spec)); cause == nil || cause.Error() != want {
		t.Fatalf("want cause %q, got %v", want, cause)
	}
}
