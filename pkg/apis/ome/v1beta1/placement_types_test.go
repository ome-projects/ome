package v1beta1

import (
	"strings"
	"testing"

	"k8s.io/utils/ptr"
)

func TestSplitSpecCeiling(t *testing.T) {
	type want struct{ engine, decoder, router int32 }
	for _, tt := range []struct {
		name  string
		split *SplitSpec
		want  want
	}{
		{name: "no split declares no cap", want: want{}},
		{name: "an engine key caps only the engine", split: &SplitSpec{MaxPerCluster: &SplitCeilings{Engine: ptr.To[int32](60)}}, want: want{engine: 60}},
		{name: "default caps every component the map does not name", split: &SplitSpec{MaxPerCluster: &SplitCeilings{Default: ptr.To[int32](60), Router: ptr.To[int32](8)}}, want: want{engine: 60, decoder: 60, router: 8}},
		{name: "a key wins over default", split: &SplitSpec{MaxPerCluster: &SplitCeilings{Default: ptr.To[int32](60), Engine: ptr.To[int32](40), Decoder: ptr.To[int32](20)}}, want: want{engine: 40, decoder: 20, router: 60}},
		{name: "a map without default caps only the components it names", split: &SplitSpec{MaxPerCluster: &SplitCeilings{Router: ptr.To[int32](8)}}, want: want{router: 8}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := want{
				engine:  tt.split.Ceiling(EngineComponent),
				decoder: tt.split.Ceiling(DecoderComponent),
				router:  tt.split.Ceiling(RouterComponent),
			}
			if got != tt.want {
				t.Errorf("Ceiling() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Split placement can limit each component separately.

// split.maxPerCluster caps each component by key. It is the only per-cluster
// cap, so split carries no maxReplicasPerCluster and no rule that reads one.
func TestInferenceServiceCRD_SplitCapsEachComponent(t *testing.T) {
	spec := requireSchemaProperty(t, loadInferenceServiceCRDSchema(t), "spec")
	split := requireSchemaProperty(t, requireSchemaProperty(t, spec, "placement"), "split")
	ceilings := requireSchemaProperty(t, split, "maxPerCluster")
	if ceilings.MinProperties == nil || *ceilings.MinProperties != 1 {
		t.Errorf("split.maxPerCluster minProperties = %v, want 1", ceilings.MinProperties)
	}
	for _, key := range []string{"default", "engine", "decoder", "router"} {
		cap := requireSchemaProperty(t, ceilings, key)
		if cap.Minimum == nil || *cap.Minimum != 1 {
			t.Errorf("split.maxPerCluster.%s minimum = %v, want 1", key, cap.Minimum)
		}
	}
	if len(ceilings.Properties) != 4 {
		t.Errorf("split.maxPerCluster has %d keys, want default, engine, decoder and router", len(ceilings.Properties))
	}
	if _, found := split.Properties["maxReplicasPerCluster"]; found {
		t.Error("split has a maxReplicasPerCluster property; maxPerCluster is the only per-cluster cap")
	}
	for _, validation := range split.XValidations {
		if strings.Contains(validation.Rule, "maxReplicasPerCluster") {
			t.Errorf("split keeps a rule on maxReplicasPerCluster: %q", validation.Rule)
		}
	}
}

// The placement schema checks ratios on split services.

const ratioSplitOnlyRule = "!has(self.clusterAffinity) || !self.clusterAffinity.exists(t, has(t.weights)) || (self.mode == 'Split' && !has(self.split))"

func TestInferenceServiceCRD_RatioRules(t *testing.T) {
	root := loadInferenceServiceCRDSchema(t)
	spec := requireSchemaProperty(t, root, "spec")
	placement := requireSchemaProperty(t, spec, "placement")
	requireSchemaRules(t, "spec.placement", placement, ratioSplitOnlyRule)
	for _, v := range placement.XValidations {
		if v.Rule != ratioSplitOnlyRule && containsAny(v.Rule, "has(t.weights.default)") {
			t.Errorf("spec.placement keeps a rule that reads single weight keys: %q", v.Rule)
		}
	}

	affinity := requireSchemaProperty(t, placement, "clusterAffinity")
	weights := requireSchemaProperty(t, *affinity.Items.Schema, "weights")
	if len(weights.Properties) != 4 {
		t.Errorf("weights keys = %d, want 4: only default, engine, decoder and router hold a ratio", len(weights.Properties))
	}
	for _, key := range []string{"default", "engine", "decoder", "router"} {
		ratio := requireSchemaProperty(t, weights, key)
		if ratio.Type != "object" {
			t.Errorf("%s type = %q, want object: every weight key holds a {min, max} ratio", key, ratio.Type)
		}
		if len(ratio.Required) != 0 {
			t.Errorf("%s required = %v, want none: an omitted min or max counts as 1", key, ratio.Required)
		}
		for _, field := range []string{"min", "max"} {
			bound := requireSchemaProperty(t, ratio, field)
			if bound.Minimum == nil || *bound.Minimum != 1 {
				t.Errorf("%s.%s minimum = %v, want 1", key, field, bound.Minimum)
			}
		}
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
