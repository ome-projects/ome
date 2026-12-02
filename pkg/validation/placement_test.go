package validation

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/placement/affinity"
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

// Split placement checks replica limits for each cluster.

func TestValidatePlacementIntent_SplitMaxPerCluster(t *testing.T) {
	// service places the components with Split and the given split block;
	// mode, when given, replaces the mode and adds any clusterAffinity.
	service := func(components, split string, mode ...string) string {
		selection := `"mode":"Split"`
		if len(mode) > 0 {
			selection = mode[0]
		}
		return `{"spec":{` + components + `,"placement":{"policy":"ClusterAffinity",` + selection + `,"split":` + split + `}}}`
	}
	pdr := `"engine":{},"decoder":{},"router":{"minReplicas":2}`
	engineOnly := `"mode":"Split","clusterAffinity":[{"weights":{"engine":{"min":1}},"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]`
	for _, tt := range []struct {
		name, payload, wantErr string
	}{
		{name: "a cap for every component is valid", payload: service(pdr, `{"maxPerCluster":{"default":60,"router":8}}`)},
		{name: "an engine cap alone is valid", payload: service(pdr, `{"maxPerCluster":{"engine":60}}`)},
		{
			name:    "a decoder cap without a decoder is rejected",
			payload: service(`"engine":{}`, `{"maxPerCluster":{"decoder":4}}`),
			wantErr: "spec.placement.split.maxPerCluster.decoder names a component the service does not declare",
		},
		{
			name:    "a router cap without a router is rejected",
			payload: service(`"engine":{},"decoder":{}`, `{"maxPerCluster":{"router":4}}`),
			wantErr: "spec.placement.split.maxPerCluster.router names a component the service does not declare",
		},
		{
			name:    "a cap beside weights is rejected, because weights replace the split block",
			payload: service(pdr, `{"maxPerCluster":{"router":4}}`, engineOnly),
			wantErr: "clusterAffinity weights are allowed only in Split and replace spec.placement.split; remove split",
		},
		{
			name:    "a router cap is rejected in SplitByCapacity, which never divides the routers",
			payload: service(pdr, `{"maxPerCluster":{"router":4}}`, `"mode":"SplitByCapacity"`),
			wantErr: "spec.placement.split.maxPerCluster.router applies only when Split divides the routers",
		},
		{
			name:    "a default cap beside weights is rejected",
			payload: service(pdr, `{"maxPerCluster":{"default":4}}`, engineOnly),
			wantErr: "remove split",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{}
			if err := json.Unmarshal([]byte(tt.payload), source); err != nil {
				t.Fatalf("%v: %s", err, tt.payload)
			}
			err := ValidatePlacementIntent(source)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("error %v does not contain %q", err, tt.wantErr)
			}
		})
	}
}

// Placement validation checks how a service selects its policy.

func TestValidatePlacementIntent_PolicyMissingOrUnknown_Rejected(t *testing.T) {
	for _, tt := range []struct {
		name, payload string
		invalid       bool
	}{
		{name: "ordinary local", payload: `{}`},
		{name: "annotation source", payload: `{"metadata":{"annotations":{"ome.io/cluster-selector":"region=west"}}}`, invalid: true},
		{name: "empty selector annotation", payload: `{"metadata":{"annotations":{"ome.io/cluster-selector":""}}}`, invalid: true},
		{name: "empty placement", payload: `{"spec":{"placement":{}}}`, invalid: true},
		{name: "mode without policy", payload: `{"spec":{"placement":{"mode":"Single"}}}`, invalid: true},
		{name: "retired policy", payload: `{"spec":{"placement":{"policy":"Legacy","mode":"Single"}}}`, invalid: true},
		{name: "unknown policy", payload: `{"spec":{"placement":{"policy":"Unknown","mode":"Single"}}}`, invalid: true},
		{name: "explicit policy", payload: `{"spec":{"placement":{"policy":"ClusterAffinity","mode":"Single"}}}`},
		{name: "plan requires policy", payload: `{"status":{"placement":{"plan":{"id":"accepted"}}}}`, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{}
			if err := json.Unmarshal([]byte(tt.payload), source); err != nil {
				t.Fatal(err)
			}
			before := source.DeepCopy()
			err := ValidatePlacementIntent(source)
			if diff := cmp.Diff(tt.invalid, err != nil); diff != "" {
				t.Fatalf("validation (-want +got):\n%s; %v", diff, err)
			}
			if diff := cmp.Diff(before, source); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestValidatePlacementPolicyUpdate_PolicyRemovedOrDowngraded_Rejected(t *testing.T) {
	for _, tt := range []struct {
		name     string
		old, new *v1beta1.PlacementSpec
		invalid  bool
	}{
		{name: "local remains local"},
		{name: "local adds placement", new: &v1beta1.PlacementSpec{}},
		{name: "unselected policy changes mode", old: &v1beta1.PlacementSpec{Mode: v1beta1.PlacementModeSingle}, new: &v1beta1.PlacementSpec{Mode: v1beta1.PlacementModeAll}},
		{name: "explicit policy selection", old: &v1beta1.PlacementSpec{}, new: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}},
		{name: "new policy retained", old: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}, new: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}},
		{name: "block placement removal", old: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}, invalid: true},
		{name: "block policy removal", old: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}, new: &v1beta1.PlacementSpec{}, invalid: true},
		{name: "block explicit downgrade", old: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicyClusterAffinity}, new: &v1beta1.PlacementSpec{Policy: v1beta1.PlacementPolicy("Legacy")}, invalid: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidatePlacementPolicyUpdate(&v1beta1.InferenceServiceSpec{Placement: tt.old}, &v1beta1.InferenceServiceSpec{Placement: tt.new})
			if diff := cmp.Diff(tt.invalid, err != nil); diff != "" {
				t.Fatalf("handoff (-want +got):\n%s; %v", diff, err)
			}
		})
	}
}

// The placement examples use the supported weight fields and values.

var docsYAMLBlock = regexp.MustCompile("(?s)```yaml\n(.*?)```")

// docsIntegerWeight finds a weight key that holds an integer, inline or on its
// own line under a weights block.
var docsIntegerWeight = regexp.MustCompile(`(?m)weights:\s*\{[^\n]*\b(default|engine|decoder|router):\s*\d|weights:\s*\n(\s+\w+:.*\n)*?\s+(default|engine|decoder|router):\s*\d`)

// docsAliasKey finds a *Replicas weight key, which OME does not read.
var docsAliasKey = regexp.MustCompile(`\b(default|engine|decoder|router)Replicas:`)

// The number of complete InferenceService examples in the placement docs that
// set weights.
const docsRatioExamples = 3

// Every complete InferenceService example in the placement docs must decode
// strictly and pass the checks the API server applies to weights: weights only
// in Split without a split block. No YAML block, fragments included, gives a
// weight key an integer or uses a *Replicas key.
func TestPlacementDocsExamplesDoNotMixForms(t *testing.T) {
	doc, err := os.ReadFile("../../docs/multicluster-placement.md")
	if err != nil {
		t.Fatal(err)
	}
	withRatios := 0
	for i, m := range docsYAMLBlock.FindAllSubmatch(doc, -1) {
		if found := docsIntegerWeight.Find(m[1]); found != nil {
			t.Errorf("yaml block %d gives a weight key an integer: %q", i+1, found)
		}
		if found := docsAliasKey.Find(m[1]); found != nil {
			t.Errorf("yaml block %d uses a *Replicas key: %q", i+1, found)
		}
		if !strings.Contains(string(m[1]), "kind: InferenceService") {
			continue
		}
		var isvc v1beta1.InferenceService
		if err := yaml.UnmarshalStrict(m[1], &isvc); err != nil {
			t.Errorf("yaml block %d does not decode as an InferenceService: %v", i+1, err)
			continue
		}
		if err := droppedKeys(m[1], &isvc); err != nil {
			t.Errorf("yaml block %d (%s): %v", i+1, isvc.Name, err)
			continue
		}
		if isvc.Spec.Placement == nil {
			continue
		}
		if err := ValidateRatioForm(isvc.Spec.Placement); err != nil {
			t.Errorf("yaml block %d (%s): %v", i+1, isvc.Name, err)
		}
		if affinity.UsesRatios(isvc.Spec.Placement.ClusterAffinity) {
			withRatios++
		}
	}
	if withRatios < docsRatioExamples {
		t.Fatalf("found %d InferenceService examples that set weights, want at least %d", withRatios, docsRatioExamples)
	}
}

// The integer and alias checks catch what they are meant to catch.
func TestPlacementDocsPatterns(t *testing.T) {
	for _, block := range []string{
		"- weights: {engine: 3, decoder: 1}\n",
		"- weights: {engine: {min: 3}, decoder: 1}\n",
		"weights:\n  engine: {min: 1}\n  default: 3\n",
	} {
		if docsIntegerWeight.FindString(block) == "" {
			t.Errorf("integer weight not found in %q", block)
		}
	}
	for _, block := range []string{
		"- weights: {engine: {min: 3}, decoder: {min: 1}}\n",
		"weights:\n  default: {min: 1}\nmatchFields: []\nreplicas: 3\n",
	} {
		if found := docsIntegerWeight.FindString(block); found != "" {
			t.Errorf("integer weight %q reported in %q", found, block)
		}
	}
	if docsAliasKey.FindString("weights: {engineReplicas: {min: 1}}") == "" {
		t.Error("*Replicas key not found")
	}
}

// droppedKeys reports a key of the example that the decoded object does not
// carry. Strict decoding does not reach inside PlacementSpec, which has its own
// decoder, so a misspelled key there would otherwise vanish.
func droppedKeys(src []byte, decoded *v1beta1.InferenceService) error {
	orig, err := yaml.YAMLToJSON(src)
	if err != nil {
		return err
	}
	round, err := json.Marshal(decoded)
	if err != nil {
		return err
	}
	var a, b any
	if err := json.Unmarshal(orig, &a); err != nil {
		return err
	}
	if err := json.Unmarshal(round, &b); err != nil {
		return err
	}
	return missingKey("", a, b)
}

func missingKey(path string, want, got any) error {
	switch w := want.(type) {
	case map[string]any:
		g, _ := got.(map[string]any)
		for k, v := range w {
			gv, ok := g[k]
			if !ok {
				return fmt.Errorf("key %s.%s is unknown and was dropped", path, k)
			}
			if err := missingKey(path+"."+k, v, gv); err != nil {
				return err
			}
		}
	case []any:
		g, _ := got.([]any)
		for i, v := range w {
			if i >= len(g) {
				return fmt.Errorf("list %s lost element %d", path, i)
			}
			if err := missingKey(fmt.Sprintf("%s[%d]", path, i), v, g[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// Split placement validates the components and limits named in a ratio.

func ratioTerm(cluster string, w *v1beta1.ClusterAffinityWeights) v1beta1.ClusterAffinityTerm {
	return v1beta1.ClusterAffinityTerm{
		Weights: w,
		MatchFields: []v1beta1.ClusterSelectorRequirement{
			{Key: "metadata.name", Operator: "In", Values: []string{cluster}},
		},
	}
}

func TestValidateRatioForm(t *testing.T) {
	ratio := &v1beta1.ReplicaRatio{Min: ptr.To[int32](2)}
	plainWeights := &v1beta1.ClusterAffinityWeights{Engine: ratio}
	emptyWeights := &v1beta1.ClusterAffinityWeights{Engine: &v1beta1.ReplicaRatio{}}
	const splitMsg = "clusterAffinity weights are allowed only in Split and replace spec.placement.split; remove split"

	for _, tt := range []struct {
		name    string
		p       *v1beta1.PlacementSpec
		wantErr string
	}{
		{name: "nil placement", p: nil},
		{name: "plain keys only", p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", plainWeights), ratioTerm("cluster-b", plainWeights)},
		}},
		{name: "empty ratio", p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", emptyWeights), ratioTerm("cluster-b", plainWeights)},
		}},
		{name: "unweighted with split block", p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			Split:           &v1beta1.SplitSpec{Replicas: ptr.To[int32](4), MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](3)}},
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", nil)},
		}},
		{name: "empty ratio with split replicas", wantErr: splitMsg, p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			Split:           &v1beta1.SplitSpec{Replicas: ptr.To[int32](4)},
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", emptyWeights)},
		}},
		{name: "plain key with split replicas", wantErr: splitMsg, p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			Split:           &v1beta1.SplitSpec{Replicas: ptr.To[int32](4)},
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", plainWeights)},
		}},
		{name: "plain key with split maxPerCluster", wantErr: splitMsg, p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplit,
			Split:           &v1beta1.SplitSpec{MaxPerCluster: &v1beta1.SplitCeilings{Engine: ptr.To[int32](3)}},
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", plainWeights)},
		}},
		{name: "plain key in SplitByCapacity", wantErr: splitMsg, p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeSplitByCapacity,
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", plainWeights)},
		}},
		{name: "plain key in All", wantErr: splitMsg, p: &v1beta1.PlacementSpec{
			Mode:            v1beta1.PlacementModeAll,
			ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", plainWeights)},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateRatioForm(tt.p)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidatePlacementRatioUndeclaredComponent(t *testing.T) {
	spec := func(w *v1beta1.ClusterAffinityWeights, router *v1beta1.RouterSpec) *v1beta1.InferenceServiceSpec {
		return &v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{},
			Router: router,
			Placement: &v1beta1.PlacementSpec{
				Policy:          v1beta1.PlacementPolicyClusterAffinity,
				Mode:            v1beta1.PlacementModeSplit,
				ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", w)},
			},
		}
	}
	err := ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Decoder: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil))
	if err == nil || !strings.Contains(err.Error(), "weights.decoder names") || !strings.Contains(err.Error(), "does not declare") {
		t.Fatalf("decoder without a decoder: error = %v", err)
	}
	err = ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Decoder: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil))
	if err == nil || !strings.Contains(err.Error(), "weights.decoder names") {
		t.Fatalf("decoder without a decoder: error = %v", err)
	}
	err = ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Router: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil))
	if err == nil || !strings.Contains(err.Error(), "weights.router names") {
		t.Fatalf("router without a router: error = %v", err)
	}
	err = ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Router: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil))
	if err == nil || !strings.Contains(err.Error(), "weights.router names") {
		t.Fatalf("router without a router: error = %v", err)
	}
	err = ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Router: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}}))
	if err != nil {
		t.Fatalf("router with a router: unexpected error %v", err)
	}
	withDecoder := spec(&v1beta1.ClusterAffinityWeights{
		Decoder: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil)
	withDecoder.Decoder = &v1beta1.DecoderSpec{}
	if err := ValidatePlacement(withDecoder); err != nil {
		t.Fatalf("decoder with a decoder: unexpected error %v", err)
	}
	noEngine := spec(&v1beta1.ClusterAffinityWeights{
		Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil)
	noEngine.Engine = nil
	noEngine.Decoder = &v1beta1.DecoderSpec{}
	err = ValidatePlacement(noEngine)
	if err == nil || !strings.Contains(err.Error(), "weights.engine") || !strings.Contains(err.Error(), "does not declare") {
		t.Fatalf("engine without an engine: error = %v", err)
	}
	if err := ValidatePlacement(spec(&v1beta1.ClusterAffinityWeights{
		Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)},
	}, nil)); err != nil {
		t.Fatalf("engine with an engine: unexpected error %v", err)
	}
}

func TestValidatePlacementRatioRouterMinimumNamesTheKeys(t *testing.T) {
	for _, w := range []*v1beta1.ClusterAffinityWeights{
		{Default: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)}},
		{Router: &v1beta1.ReplicaRatio{Min: ptr.To[int32](1)}},
	} {
		spec := &v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{},
			Router: &v1beta1.RouterSpec{},
			Placement: &v1beta1.PlacementSpec{
				Policy:          v1beta1.PlacementPolicyClusterAffinity,
				Mode:            v1beta1.PlacementModeSplit,
				ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", w)},
			},
		}
		err := ValidatePlacement(spec)
		if err == nil || !strings.Contains(err.Error(), "weights.default or weights.router; set a positive router.minReplicas") {
			t.Fatalf("error = %v, want the router minimum message naming the keys", err)
		}
	}
}

func TestAutoscalerPolicySplitCeilingWarningRatioForm(t *testing.T) {
	ref := &v1beta1.AutoscalerPolicyRef{Name: "example-policy"}
	for name, weights := range map[string]*v1beta1.ClusterAffinityWeights{
		"plain key": {Engine: &v1beta1.ReplicaRatio{Min: ptr.To[int32](2)}},
	} {
		build := func(maxReplicas int) *v1beta1.InferenceService {
			isvc := isvcWithPolicyRefs(ref, nil, nil)
			isvc.Spec.Engine.MaxReplicas = maxReplicas
			isvc.Spec.Placement = &v1beta1.PlacementSpec{
				Mode:            v1beta1.PlacementModeSplit,
				ClusterAffinity: []v1beta1.ClusterAffinityTerm{ratioTerm("cluster-a", weights)},
			}
			return isvc
		}
		got := AutoscalerPolicySplitCeilingWarning(build(0))
		for _, want := range []string{"maxReplicas", "engine", v1beta1.PlacementPolicyPreflightReasonUnboundedSplitCeiling} {
			if !strings.Contains(got, want) {
				t.Errorf("%s: warning %q does not mention %s", name, got, want)
			}
		}
		if got := AutoscalerPolicySplitCeilingWarning(build(40)); got != "" {
			t.Errorf("%s: unexpected warning with maxReplicas set: %q", name, got)
		}
	}
}

// Split placement accepts weights for declared components.

func TestValidatePlacementIntent_ComponentWeights_OnlyDeclaredComponentsInSplit(t *testing.T) {
	term := func(weights string) string {
		return `[{` + weights + `"matchFields":[{"key":"metadata.name","operator":"In","values":["cluster-a"]}]}]`
	}
	service := func(components, placement string) string {
		return `{"spec":{` + components + `,"placement":{` + placement + `}}}`
	}
	pd := `"engine":{},"decoder":{}`
	for _, tt := range []struct {
		name, payload, wantErr string
	}{
		{
			name:    "Split engine and decoder weights are valid",
			payload: service(pd, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"engine":{"min":2},"decoder":{"min":1}},`)),
		},
		{
			name:    "a router weight needs a router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"router":{"min":1}},`)),
			wantErr: "set a positive router.minReplicas",
		},
		{
			name:    "a router weight with a minimum divides the routers",
			payload: service(pd+`,"router":{"minReplicas":2}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"router":{"min":1}},`)),
		},
		{
			name:    "a default weight needs a router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"default":{"min":2}},`)),
			wantErr: "set a positive router.minReplicas",
		},
		{
			name:    "a default weight on a service without a router is valid",
			payload: service(pd, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"default":{"min":2}},`)),
		},
		{
			name:    "an engine weight does not need a router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"engine":{"min":2}},`)),
		},
		{
			name:    "a Split source without weights divides its routers, so it needs a router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(``)),
			wantErr: "set a positive router.minReplicas",
		},
		{
			name:    "a Split source without affinity divides its routers, so it needs a router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Split"`),
			wantErr: "set a positive router.minReplicas",
		},
		{
			name:    "a Split source without weights and with a router minimum is valid",
			payload: service(pd+`,"router":{"minReplicas":2}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(``)),
		},
		{
			name:    "All needs no router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"All","clusterAffinity":`+term(``)),
		},
		{
			name:    "Single needs no router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"Single","clusterAffinity":`+term(``)),
		},
		{
			name:    "SplitByCapacity needs no router minimum",
			payload: service(pd+`,"router":{}`, `"policy":"ClusterAffinity","mode":"SplitByCapacity","clusterAffinity":`+term(``)),
		},
		{
			name:    "a router weight without a router is rejected",
			payload: service(pd, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"router":{"min":1}},`)),
			wantErr: "clusterAffinity[0].weights.router names a component the service does not declare",
		},
		{
			name:    "an engine weight on a decoder-only service is rejected",
			payload: service(`"decoder":{}`, `"policy":"ClusterAffinity","mode":"Split","clusterAffinity":`+term(`"weights":{"engine":{"min":2}},`)),
			wantErr: "clusterAffinity[0].weights.engine names a component the service does not declare",
		},
		{
			name:    "weights are accepted only in static Split",
			payload: service(pd, `"policy":"ClusterAffinity","mode":"SplitByCapacity","clusterAffinity":`+term(`"weights":{"decoder":{"min":1}},`)),
			wantErr: "clusterAffinity weights are allowed only in Split",
		},
		{
			name:    "the per-component policy is not recognized",
			payload: service(pd, `"policy":"ComponentAffinity","mode":"Split"`),
			wantErr: "spec.placement.policy must be ClusterAffinity; the ComponentAffinity policy was removed",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &v1beta1.InferenceService{}
			if err := json.Unmarshal([]byte(tt.payload), source); err != nil {
				t.Fatal(err)
			}
			err := ValidatePlacementIntent(source)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("error %v does not contain %q", err, tt.wantErr)
			}
		})
	}
}
