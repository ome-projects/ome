package v1beta1

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

const testTrafficMapPublisherObservedOptionsDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

const testTrafficMapPublisherPlanCompatibilityDigest = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

func TestTrafficMapPublisherStatusJSONRoundTrip(t *testing.T) {
	status := TrafficMapStatus{
		Published: true,
		Publisher: &TrafficMapPublisherStatus{
			PublisherName:         "example-publisher",
			ClaimedTargets:        []string{"example-system/model-service", "example-system/retired-service"},
			ObservedOptionsDigest: testTrafficMapPublisherObservedOptionsDigest,
			LastPositive: &TrafficMapPublisherLastPositive{
				TrafficMapGeneration:    12,
				ObservedISVCGeneration:  42,
				PlanCompatibilityDigest: testTrafficMapPublisherPlanCompatibilityDigest,
				Targets: []TrafficMapPublisherTarget{
					{Target: "example-system/model-service", Weight: 60},
					{Target: "example-system/retired-service", Weight: 0},
				},
			},
		},
	}

	raw, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	for _, field := range []string{
		`"lastPositive"`,
		`"trafficMapGeneration"`,
		`"observedISVCGeneration"`,
		`"planCompatibilityDigest"`,
		`"targets"`,
		`"target"`,
		`"weight"`,
	} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("serialized publisher snapshot is missing %s: %s", field, raw)
		}
	}
	var roundTripped TrafficMapStatus
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if !reflect.DeepEqual(roundTripped.Publisher, status.Publisher) {
		t.Fatalf("publisher status after round trip = %#v, want %#v", roundTripped.Publisher, status.Publisher)
	}
	if !roundTripped.Published {
		t.Fatal("published status after round trip = false, want true")
	}
}

func TestTrafficMapPublisherStatusDeepCopyIsIndependent(t *testing.T) {
	original := &TrafficMap{
		Status: TrafficMapStatus{
			Publisher: &TrafficMapPublisherStatus{
				PublisherName:         "example-publisher",
				ClaimedTargets:        []string{"example-system/model-service", "example-system/retired-service"},
				ObservedOptionsDigest: testTrafficMapPublisherObservedOptionsDigest,
				LastPositive: &TrafficMapPublisherLastPositive{
					TrafficMapGeneration:    12,
					ObservedISVCGeneration:  42,
					PlanCompatibilityDigest: testTrafficMapPublisherPlanCompatibilityDigest,
					Targets: []TrafficMapPublisherTarget{
						{Target: "example-system/model-service", Weight: 60},
						{Target: "example-system/retired-service", Weight: 0},
					},
				},
			},
		},
	}

	cloned := original.DeepCopy()
	cloned.Status.Publisher.ClaimedTargets[0] = "example-system/other-service"
	cloned.Status.Publisher.LastPositive.TrafficMapGeneration = 13
	cloned.Status.Publisher.LastPositive.Targets[0].Target = "example-system/other-service"
	cloned.Status.Publisher.LastPositive.Targets[0].Weight = 100

	if got := original.Status.Publisher.ClaimedTargets[0]; got != "example-system/model-service" {
		t.Errorf("original claimed target = %q after clone mutation", got)
	}
	if got := original.Status.Publisher.LastPositive.TrafficMapGeneration; got != 12 {
		t.Errorf("original snapshot TrafficMap generation = %d after clone mutation", got)
	}
	if got := original.Status.Publisher.LastPositive.Targets[0]; got != (TrafficMapPublisherTarget{
		Target: "example-system/model-service", Weight: 60,
	}) {
		t.Errorf("original snapshot target = %#v after clone mutation", got)
	}
}

func TestTrafficMapPublisherStatusOmitsDigestBeforeFirstSuccess(t *testing.T) {
	raw, err := json.Marshal(TrafficMapPublisherStatus{
		PublisherName:  "example-publisher",
		ClaimedTargets: []string{"example-system/model-service"},
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	if strings.Contains(string(raw), `"observedOptionsDigest"`) {
		t.Fatalf("pre-mutation publisher status unexpectedly contains observedOptionsDigest: %s", raw)
	}
	if strings.Contains(string(raw), `"lastPositive"`) {
		t.Fatalf("publisher status without a snapshot unexpectedly contains lastPositive: %s", raw)
	}
}

func TestTrafficMapStatusOmitsEmptyPublisher(t *testing.T) {
	raw, err := json.Marshal(TrafficMapStatus{})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	if strings.Contains(string(raw), `"publisher"`) {
		t.Fatalf("empty status unexpectedly contains publisher: %s", raw)
	}
}

func TestTrafficMapEntry_ObservedProvenanceIsOmittedWhenUnused(t *testing.T) {
	// An entry generated without the optional observed inputs must serialize
	// exactly as it did before they existed: no probe object, no capacity
	// source, no reported count. A consumer that has not opted in should not be
	// able to tell the fields were added.
	raw, err := json.Marshal(TrafficMapEntry{Cluster: "cluster-a", Weight: 70, Healthy: true})
	if err != nil {
		t.Fatalf("Marshal entry: %v", err)
	}
	if got, want := string(raw), `{"cluster":"cluster-a","weight":70,"healthy":true}`; got != want {
		t.Fatalf("entry without observed inputs:\n got %s\nwant %s", got, want)
	}
}

func TestTrafficMapCapacity_ReportedDistinguishesZeroFromAbsent(t *testing.T) {
	// Reported is a pointer because "the home reported it can serve nothing"
	// and "the home was never asked" must not collapse to the same value. The
	// first is a real signal that drives Allocated to 0; the second means the
	// control-plane plan stands. A plain int32 would render both as 0.
	zero := int32(0)
	withZero, err := json.Marshal(TrafficMapCapacity{Allocated: 7, Reported: &zero})
	if err != nil {
		t.Fatalf("Marshal reported-zero: %v", err)
	}
	if got, want := string(withZero), `{"allocated":7,"reported":0}`; got != want {
		t.Fatalf("reported zero:\n got %s\nwant %s", got, want)
	}

	absent, err := json.Marshal(TrafficMapCapacity{Allocated: 7})
	if err != nil {
		t.Fatalf("Marshal reported-absent: %v", err)
	}
	if got, want := string(absent), `{"allocated":7}`; got != want {
		t.Fatalf("reported absent:\n got %s\nwant %s", got, want)
	}
}

func TestTrafficMapCapacity_FallbackReasonRoundTrips(t *testing.T) {
	in := TrafficMapCapacity{
		Allocated:      7,
		FallbackReason: "capacity endpoint returned HTTP 503",
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal capacity fallback: %v", err)
	}
	var out TrafficMapCapacity
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal capacity fallback: %v", err)
	}
	if out != in {
		t.Fatalf("capacity fallback round trip:\n got %+v\nwant %+v", out, in)
	}
}

func TestTrafficMapProbe_RoundTrips(t *testing.T) {
	// An inconclusive attempt does not reopen a previously gated home, so the
	// latest result and current gate must survive independently.
	in := TrafficMapProbe{
		PolicyDigest:        "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Result:              ProbeResultUnknown,
		Gated:               true,
		ConsecutiveFailures: 3,
		Message:             "HTTP 429 (not in accept or gate list)",
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal probe: %v", err)
	}
	var out TrafficMapProbe
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal probe: %v", err)
	}
	if out != in {
		t.Fatalf("probe round trip:\n got %+v\nwant %+v", out, in)
	}
}

func TestTrafficMapEntry_DrainRefsRoundTrip(t *testing.T) {
	in := TrafficMapEntry{
		Cluster:   "cluster-a",
		Weight:    0,
		Healthy:   true,
		DrainRefs: []string{"drain-a", "maintenance-a"},
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out TrafficMapEntry
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in.DrainRefs, out.DrainRefs) {
		t.Fatalf("DrainRefs = %v, want %v", out.DrainRefs, in.DrainRefs)
	}
}

// The traffic map schema checks its entries and publisher status.

func TestTrafficMapCRD_EntrySchema(t *testing.T) {
	root := loadTrafficMapCRDSchema(t)
	spec := requireSchemaProperty(t, root, "spec")
	entries := requireSchemaProperty(t, spec, "entries")
	if entries.Items == nil || entries.Items.Schema == nil {
		t.Fatal("spec.entries has no item schema")
	}
	weight := requireSchemaProperty(t, *entries.Items.Schema, "weight")
	if weight.Minimum == nil || *weight.Minimum != 0 {
		t.Errorf("spec.entries[].weight minimum = %v, want 0", weight.Minimum)
	}
	if weight.Maximum == nil || *weight.Maximum != 1_000_000 {
		t.Errorf("spec.entries[].weight maximum = %v, want 1000000", weight.Maximum)
	}
	entry := *entries.Items.Schema
	capacity := requireSchemaProperty(t, entry, "capacity")
	factor := requireSchemaProperty(t, capacity, "factor")
	if factor.Default != nil {
		t.Errorf("spec.entries[].capacity.factor default = %s, want none to avoid defaulting/update churn", factor.Default.Raw)
	}
	probe := requireSchemaProperty(t, entry, "probe")
	requireSchemaProperty(t, probe, "gated")
	policyDigest := requireSchemaProperty(t, probe, "policyDigest")
	if got, want := policyDigest.Pattern, `^sha256:[0-9a-f]{64}$`; got != want {
		t.Errorf("spec.entries[].probe.policyDigest pattern = %q, want %q", got, want)
	}
}

func TestTrafficMapCRD_PublisherStatusJournal(t *testing.T) {
	root := loadTrafficMapCRDSchema(t)
	status := requireSchemaProperty(t, root, "status")
	requireTrafficMapOptionalProperties(t, "status", status, "published", "publisher")
	if _, found := status.Properties["programmed"]; found {
		t.Error("status.programmed must not be in the TrafficMap CRD schema")
	}
	publisher := requireSchemaProperty(t, status, "publisher")
	requireTrafficMapRequiredProperties(t, "status.publisher", publisher, "publisherName")
	requireTrafficMapOptionalProperties(t, "status.publisher", publisher,
		"claimedTargets", "observedOptionsDigest", "lastPositive")

	name := requireSchemaProperty(t, publisher, "publisherName")
	requireTrafficMapLengthBounds(t, "status.publisher.publisherName", name, 1, MaxTrafficMapPublisherNameLength)

	requireTrafficMapStringSetBounds(t, "status.publisher.claimedTargets",
		requireSchemaProperty(t, publisher, "claimedTargets"),
	)
	optionsDigest := requireSchemaProperty(t, publisher, "observedOptionsDigest")
	if got, want := optionsDigest.Pattern, `^sha256:[0-9a-f]{64}$`; got != want {
		t.Errorf("status.publisher.observedOptionsDigest pattern = %q, want %q", got, want)
	}
	lastPositive := requireSchemaProperty(t, publisher, "lastPositive")
	requireTrafficMapRequiredProperties(t, "status.publisher.lastPositive", lastPositive,
		"trafficMapGeneration", "observedISVCGeneration", "planCompatibilityDigest", "targets")

	trafficMapGeneration := requireSchemaProperty(t, lastPositive, "trafficMapGeneration")
	requireTrafficMapPositiveInt64(t, "status.publisher.lastPositive.trafficMapGeneration", trafficMapGeneration)
	observedISVCGeneration := requireSchemaProperty(t, lastPositive, "observedISVCGeneration")
	requireTrafficMapPositiveInt64(t, "status.publisher.lastPositive.observedISVCGeneration", observedISVCGeneration)

	compatibilityDigest := requireSchemaProperty(t, lastPositive, "planCompatibilityDigest")
	if got, want := compatibilityDigest.Pattern, `^sha256:[0-9a-f]{64}$`; got != want {
		t.Errorf("status.publisher.lastPositive.planCompatibilityDigest pattern = %q, want %q", got, want)
	}

	targets := requireSchemaProperty(t, lastPositive, "targets")
	if targets.XListType == nil || *targets.XListType != "map" {
		t.Errorf("status.publisher.lastPositive.targets list type = %v, want map", targets.XListType)
	}
	if !slices.Equal(targets.XListMapKeys, []string{"target"}) {
		t.Errorf("status.publisher.lastPositive.targets list-map keys = %v, want [target]", targets.XListMapKeys)
	}
	if targets.MinItems == nil || *targets.MinItems != 1 {
		t.Errorf("status.publisher.lastPositive.targets minItems = %v, want 1", targets.MinItems)
	}
	if targets.MaxItems == nil || *targets.MaxItems != int64(MaxTrafficMapPublisherTargets) {
		t.Errorf("status.publisher.lastPositive.targets maxItems = %v, want %d",
			targets.MaxItems, MaxTrafficMapPublisherTargets)
	}
	if targets.Items == nil || targets.Items.Schema == nil {
		t.Fatal("status.publisher.lastPositive.targets has no item schema")
	}
	targetItem := *targets.Items.Schema
	requireTrafficMapRequiredProperties(t, "status.publisher.lastPositive.targets[]", targetItem, "target", "weight")
	requireTrafficMapLengthBounds(t, "status.publisher.lastPositive.targets[].target",
		requireSchemaProperty(t, targetItem, "target"), 1, MaxTrafficMapPublisherTargetLength)
	weight := requireSchemaProperty(t, targetItem, "weight")
	if weight.Type != "integer" || weight.Format != "int64" || weight.Minimum == nil || *weight.Minimum != 0 {
		t.Errorf("status.publisher.lastPositive.targets[].weight = type %q format %q minimum %v, want integer/int64/0",
			weight.Type, weight.Format, weight.Minimum)
	}
	if weight.Maximum != nil {
		t.Errorf("status.publisher.lastPositive.targets[].weight maximum = %v, want publisher-specific runtime validation",
			*weight.Maximum)
	}

	if publisher.Default != nil {
		t.Errorf("status.publisher default = %s, want none", publisher.Default.Raw)
	}
}

func requireTrafficMapPositiveInt64(t *testing.T, path string, schema apiextensionsv1.JSONSchemaProps) {
	t.Helper()
	if schema.Type != "integer" || schema.Format != "int64" || schema.Minimum == nil || *schema.Minimum != 1 {
		t.Errorf("%s = type %q format %q minimum %v, want integer/int64/1",
			path, schema.Type, schema.Format, schema.Minimum)
	}
}

func loadTrafficMapCRDSchema(t *testing.T) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "config", "crd", "full", "ome.io_trafficmaps.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	if len(crd.Spec.Versions) != 1 || crd.Spec.Versions[0].Schema == nil || crd.Spec.Versions[0].Schema.OpenAPIV3Schema == nil {
		t.Fatalf("%s: expected exactly one served version with a schema", path)
	}
	return *crd.Spec.Versions[0].Schema.OpenAPIV3Schema
}

func requireTrafficMapOptionalProperties(
	t *testing.T,
	path string,
	schema apiextensionsv1.JSONSchemaProps,
	names ...string,
) {
	t.Helper()
	for _, name := range names {
		if slices.Contains(schema.Required, name) {
			t.Errorf("%s required fields = %v, want %q optional", path, schema.Required, name)
		}
	}
}

func requireTrafficMapRequiredProperties(
	t *testing.T,
	path string,
	schema apiextensionsv1.JSONSchemaProps,
	names ...string,
) {
	t.Helper()
	for _, name := range names {
		if !slices.Contains(schema.Required, name) {
			t.Errorf("%s required fields = %v, missing %q", path, schema.Required, name)
		}
	}
}

func requireTrafficMapLengthBounds(
	t *testing.T,
	path string,
	schema apiextensionsv1.JSONSchemaProps,
	wantMin int64,
	wantMax int,
) {
	t.Helper()
	if schema.MinLength == nil || *schema.MinLength != wantMin {
		t.Errorf("%s minLength = %v, want %d", path, schema.MinLength, wantMin)
	}
	if schema.MaxLength == nil || *schema.MaxLength != int64(wantMax) {
		t.Errorf("%s maxLength = %v, want %d", path, schema.MaxLength, wantMax)
	}
}

func requireTrafficMapStringSetBounds(
	t *testing.T,
	path string,
	schema apiextensionsv1.JSONSchemaProps,
) {
	t.Helper()
	if schema.XListType == nil || *schema.XListType != "set" {
		t.Errorf("%s list type = %v, want set", path, schema.XListType)
	}
	if schema.MinItems == nil || *schema.MinItems != 1 {
		t.Errorf("%s minItems = %v, want 1", path, schema.MinItems)
	}
	if schema.MaxItems == nil || *schema.MaxItems != int64(MaxTrafficMapPublisherTargets) {
		t.Errorf("%s maxItems = %v, want %d", path, schema.MaxItems, MaxTrafficMapPublisherTargets)
	}
	if schema.Items == nil || schema.Items.Schema == nil {
		t.Fatalf("%s has no item schema", path)
	}
	requireTrafficMapLengthBounds(t, path+"[]", *schema.Items.Schema, 1, MaxTrafficMapPublisherTargetLength)
}
