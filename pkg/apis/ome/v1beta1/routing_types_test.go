package v1beta1

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
)

// The service schema checks routing settings.

const (
	routingProbeDisabledRule   = "!(has(self.disabled) && self.disabled) || (!has(self.path) && !has(self.method) && !has(self.acceptStatuses) && !has(self.gateStatuses) && !has(self.period) && !has(self.timeout) && !has(self.failureThreshold) && !has(self.successThreshold) && !has(self.allFailedPolicy))"
	routingProbeCompleteRule   = "(has(self.disabled) && self.disabled) || (has(self.path) && has(self.method) && has(self.acceptStatuses) && has(self.gateStatuses) && has(self.period) && has(self.timeout) && has(self.failureThreshold) && has(self.successThreshold) && has(self.allFailedPolicy))"
	routingPeriodPositiveRule  = "!has(self.period) || duration(self.period) > duration('0s')"
	routingTimeoutPositiveRule = "!has(self.timeout) || duration(self.timeout) > duration('0s')"
	routingTimeoutPeriodRule   = "!has(self.period) || !has(self.timeout) || duration(self.timeout) < duration(self.period)"
	routingProbeSafeGateRule   = "!has(self.gateStatuses) || !self.gateStatuses.exists(s, s == 401 || s == 403 || s == 429)"

	routingCapacityDisabledRule      = "!(has(self.disabled) && self.disabled) || (!has(self.path) && !has(self.method) && !has(self.format) && !has(self.mode) && !has(self.options) && !has(self.period) && !has(self.timeout) && !has(self.samples) && !has(self.quorum) && !has(self.maxAge))"
	routingCapacityCompleteRule      = "(has(self.disabled) && self.disabled) || (has(self.mode) && self.mode == 'StaticWeights') || (has(self.path) && has(self.method) && has(self.format) && has(self.period) && has(self.timeout) && has(self.samples) && has(self.quorum) && has(self.maxAge))"
	routingCapacityStaticWeightsRule = "!has(self.mode) || self.mode != 'StaticWeights' || (!has(self.path) && !has(self.method) && !has(self.format) && !has(self.options) && !has(self.period) && !has(self.timeout) && !has(self.samples) && !has(self.quorum) && !has(self.maxAge))"
	routingCapacityMaxAgeRule        = "!has(self.period) || !has(self.maxAge) || duration(self.maxAge) >= duration(self.period)"
	routingCapacityQuorumRule        = "!has(self.samples) || !has(self.quorum) || self.quorum <= self.samples"

	routingPublisherOptionSizeRule = "self.all(k, size(k) > 0 && size(k) <= 128 && size(self[k]) > 0 && size(self[k]) <= 4096)"
)

func TestInferenceServiceCRD_RoutingValidationRules(t *testing.T) {
	root := loadInferenceServiceCRDSchema(t)
	spec := requireSchemaProperty(t, root, "spec")

	routing := requireSchemaProperty(t, spec, "routing")
	probe := requireSchemaProperty(t, routing, "probe")
	requireSchemaRules(t, "spec.routing.probe", probe,
		routingProbeDisabledRule,
		routingProbeCompleteRule,
		routingPeriodPositiveRule,
		routingTimeoutPositiveRule,
		routingTimeoutPeriodRule,
		routingProbeSafeGateRule,
	)
	gateStatuses := requireSchemaProperty(t, probe, "gateStatuses")
	if gateStatuses.MaxItems == nil || *gateStatuses.MaxItems != 500 {
		t.Errorf("spec.routing.probe.gateStatuses maxItems = %v, want 500", gateStatuses.MaxItems)
	}

	capacity := requireSchemaProperty(t, routing, "capacity")
	requireSchemaRules(t, "spec.routing.capacity", capacity,
		routingCapacityDisabledRule,
		routingCapacityCompleteRule,
		routingCapacityStaticWeightsRule,
		routingPeriodPositiveRule,
		routingTimeoutPositiveRule,
		routingTimeoutPeriodRule,
		routingCapacityMaxAgeRule,
		routingCapacityQuorumRule,
	)
	publisher := requireSchemaProperty(t, routing, "publisher")
	options := requireSchemaProperty(t, publisher, "options")
	requireSchemaRules(t, "spec.routing.publisher.options", options, routingPublisherOptionSizeRule)
	if options.MaxProperties == nil || *options.MaxProperties != MaxRoutingPublisherOptions {
		t.Errorf("spec.routing.publisher.options maxProperties = %v, want %d", options.MaxProperties, MaxRoutingPublisherOptions)
	}

	for name, schema := range map[string]apiextensionsv1.JSONSchemaProps{
		"spec.routing.probe.method":    requireSchemaProperty(t, probe, "method"),
		"spec.routing.capacity.method": requireSchemaProperty(t, capacity, "method"),
	} {
		if len(schema.Enum) != 3 {
			t.Errorf("%s enum = %v, want exactly GET, HEAD, and POST", name, schema.Enum)
		}
		want := map[string]bool{`"GET"`: false, `"HEAD"`: false, `"POST"`: false}
		for _, value := range schema.Enum {
			if _, found := want[string(value.Raw)]; found {
				want[string(value.Raw)] = true
			}
		}
		for value, found := range want {
			if !found {
				t.Errorf("%s enum %v is missing %s", name, schema.Enum, value)
			}
		}
	}
}

// Routing durations keep their values when clients write a service.

// writeViaJSON returns an object as a controller's Update or Patch writes it:
// encoded by encoding/json, then decoded as the API server decodes a request
// body, keeping whole numbers as int64.
func writeViaJSON(t *testing.T, isvc *InferenceService) map[string]interface{} {
	t.Helper()
	data, err := json.Marshal(isvc)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]interface{}
	if err := utiljson.Unmarshal(data, &object); err != nil {
		t.Fatal(err)
	}
	return object
}

// writeViaUnstructured returns an object as a server-side apply writes it.
func writeViaUnstructured(t *testing.T, isvc *InferenceService) map[string]interface{} {
	t.Helper()
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(isvc)
	if err != nil {
		t.Fatal(err)
	}
	return object
}

// writePaths are the two ways a controller writes an object.
var writePaths = []struct {
	name  string
	write func(*testing.T, *InferenceService) map[string]interface{}
}{{"encoding/json", writeViaJSON}, {"unstructured", writeViaUnstructured}}

// writtenRouting returns spec.routing of an InferenceService written by write.
func writtenRouting(t *testing.T, routing *RoutingSpec, write func(*testing.T, *InferenceService) map[string]interface{}) map[string]interface{} {
	t.Helper()
	object := write(t, &InferenceService{Spec: InferenceServiceSpec{Routing: routing}})
	spec, _ := object["spec"].(map[string]interface{})
	written, _ := spec["routing"].(map[string]interface{})
	if written == nil {
		t.Fatalf("written object has no spec.routing: %v", object)
	}
	return written
}

// ruleErrors evaluates the CRD's validation rules for one spec.routing block.
func ruleErrors(t *testing.T, block string, value map[string]interface{}) field.ErrorList {
	t.Helper()
	v1props := requireSchemaProperty(t, requireSchemaProperty(t, requireSchemaProperty(t, loadInferenceServiceCRDSchema(t), "spec"), "routing"), block)
	var props apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(&v1props, &props, nil); err != nil {
		t.Fatal(err)
	}
	structural, err := structuralschema.NewStructural(&props)
	if err != nil {
		t.Fatal(err)
	}
	errs, _ := cel.NewValidator(structural, false, celconfig.PerCallLimit).Validate(context.Background(), field.NewPath("spec", "routing", block), structural, value, nil, celconfig.RuntimeCELCostBudget)
	return errs
}

func TestRoutingDurations_UnsetDurationsStayOutOfWrites(t *testing.T) {
	// A block that sets no poll fields must be written without period,
	// timeout or maxAge. A written "0s" reads as set to the CEL rules, so the
	// API server refuses every controller write of the InferenceService.
	for _, tc := range []struct {
		name    string
		block   string
		routing *RoutingSpec
	}{
		{name: "StaticWeights capacity", block: "capacity", routing: &RoutingSpec{Capacity: &RoutingCapacitySpec{Mode: RoutingCapacityModeStaticWeights}}},
		{name: "disabled capacity", block: "capacity", routing: &RoutingSpec{Capacity: &RoutingCapacitySpec{Disabled: true}}},
		{name: "disabled probe", block: "probe", routing: &RoutingSpec{Probe: &RoutingProbeSpec{Disabled: true}}},
	} {
		for _, path := range writePaths {
			t.Run(tc.name+" via "+path.name, func(t *testing.T) {
				written, _ := writtenRouting(t, tc.routing, path.write)[tc.block].(map[string]interface{})
				for _, key := range []string{"period", "timeout", "maxAge"} {
					if value, found := written[key]; found {
						t.Errorf("%s.%s written as %v", tc.block, key, value)
					}
				}
				if errs := ruleErrors(t, tc.block, written); len(errs) > 0 {
					t.Errorf("the API server would refuse the write: %v", errs)
				}
			})
		}
	}
}

func TestRoutingDurations_SetDurationsAreWrittenWithTheirValues(t *testing.T) {
	// Only an unset duration is left out: a duration the user set is written
	// with its value, and the block still passes the CRD's rules.
	routing := &RoutingSpec{
		Probe: &RoutingProbeSpec{
			Path: "/health", Method: "GET", AcceptStatuses: []int32{200}, GateStatuses: []int32{503},
			Period: &metav1.Duration{Duration: 10 * time.Second}, Timeout: &metav1.Duration{Duration: 3 * time.Second},
			FailureThreshold: 3, SuccessThreshold: 2, AllFailedPolicy: RoutingAllFailedPolicyPreserveTraffic,
		},
		Capacity: &RoutingCapacitySpec{
			Mode: RoutingCapacityModeReported, Path: "/capacity", Method: "GET", Format: "Report",
			Period: &metav1.Duration{Duration: 5 * time.Second}, Timeout: &metav1.Duration{Duration: 2 * time.Second},
			Samples: 3, Quorum: 2, MaxAge: &metav1.Duration{Duration: 30 * time.Second},
		},
	}
	want := map[string]map[string]interface{}{
		"probe":    {"period": "10s", "timeout": "3s"},
		"capacity": {"period": "5s", "timeout": "2s", "maxAge": "30s"},
	}
	for _, path := range writePaths {
		t.Run(path.name, func(t *testing.T) {
			written := writtenRouting(t, routing, path.write)
			for block, durations := range want {
				got, _ := written[block].(map[string]interface{})
				for key, value := range durations {
					if got[key] != value {
						t.Errorf("%s.%s written as %v, want %v", block, key, got[key], value)
					}
				}
				if errs := ruleErrors(t, block, got); len(errs) > 0 {
					t.Errorf("the API server would refuse the %s block: %v", block, errs)
				}
			}
		})
	}
}
