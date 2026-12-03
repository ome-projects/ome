package v1beta1

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

func TestReplicaReleaseKeepsItsProtocolAndBudget(t *testing.T) {
	token := "pair-v1"
	budget := intstr.FromString("25%")
	for _, tc := range []struct {
		name   string
		pacing *InferenceReplicaPacing
		want   *InferenceReplicaPacing
	}{
		{name: "no pacing"},
		{name: "service settings only", pacing: &InferenceReplicaPacing{
			Partition: ptr.To(int32(2)), RollbackToRevision: ptr.To("revision-a"),
		}},
		{name: "owner budget", pacing: &InferenceReplicaPacing{
			Partition: ptr.To(int32(2)), RollbackToRevision: ptr.To("revision-a"), MaxUnavailable: &budget,
		}, want: &InferenceReplicaPacing{MaxUnavailable: &budget}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := InferenceReplicaSpec{Paused: true, PauseMode: PauseModeFreeze, PairingProtocol: &token, Pacing: tc.pacing}
			want := InferenceReplicaSpec{PairingProtocol: &token, Pacing: tc.want}
			spec.ClearRolloutPacing()
			if !equality.Semantic.DeepEqual(spec, want) {
				t.Fatalf("release left %+v, want %+v", spec, want)
			}
			spec.ClearRolloutControl()
			want.PairingProtocol = nil
			if !equality.Semantic.DeepEqual(spec, want) {
				t.Fatalf("owner field comparison includes %+v, want %+v", spec, want)
			}
		})
	}
}

// TestParentReference_JSONShape pins the exact wire shape of the
// ParentReference sub-object so a future field rename doesn't silently
// break stored InferenceReplica objects.
func TestParentReference_JSONShape(t *testing.T) {
	pr := ParentReference{Name: "llama"}
	data, err := json.Marshal(&pr)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"name":"llama"}`
	if string(data) != want {
		t.Errorf("ParentReference JSON shape changed:\n want %s\n got %s", want, string(data))
	}
}

func TestInferenceReplicaNames(t *testing.T) {
	standalone := &InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}}
	if got := standalone.ParentName(); got != "" {
		t.Fatalf("standalone ParentName = %q, want empty", got)
	}
	if got := standalone.NamePrefix(); got != "pool-a" {
		t.Fatalf("standalone NamePrefix = %q, want pool-a", got)
	}

	projected := &InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine"},
		Spec:       InferenceReplicaSpec{ParentRef: &ParentReference{Name: "svc"}},
	}
	if got := projected.ParentName(); got != "svc" {
		t.Fatalf("projected ParentName = %q, want svc", got)
	}
	if got := projected.NamePrefix(); got != "svc" {
		t.Fatalf("projected NamePrefix = %q, want svc", got)
	}

	var absent *InferenceReplica
	if got := absent.ParentName(); got != "" {
		t.Fatalf("nil ParentName = %q, want empty", got)
	}
	if got := absent.NamePrefix(); got != "" {
		t.Fatalf("nil NamePrefix = %q, want empty", got)
	}
}

func TestInferenceReplicaSpecParentRefJSON(t *testing.T) {
	raw, err := json.Marshal(InferenceReplicaSpec{Component: EngineComponent})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "parentRef") {
		t.Fatalf("nil parentRef must be omitted, got %s", raw)
	}
	var stored InferenceReplicaSpec
	if err := json.Unmarshal([]byte(`{"parentRef":{"name":"svc"},"component":"engine","runners":[]}`), &stored); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if stored.ParentRef == nil || stored.ParentRef.Name != "svc" {
		t.Fatalf("stored parentRef = %+v, want &{Name: svc}", stored.ParentRef)
	}
}

// A spec carries one template source: rendered runners, or model and runtime
// refs. Both forms round-trip through JSON, and the refs form carries no
// runners key at all.
func TestInferenceReplicaSpec_TemplateSourceJSONRoundTrip(t *testing.T) {
	runners := InferenceReplicaSpec{
		Component: EngineComponent,
		Runners: []Runner{{
			Name: RunnerNameDefault,
			Size: 1,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"ome.io/runner": "default"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ome-container", Image: "example.com/engine:1"}}},
			},
		}},
	}
	data, err := json.Marshal(&runners)
	if err != nil {
		t.Fatalf("marshal runners form: %v", err)
	}
	for _, key := range []string{`"modelRef"`, `"runtimeRef"`} {
		if strings.Contains(string(data), key) {
			t.Fatalf("runners form must not carry %s: %s", key, data)
		}
	}
	if !strings.Contains(string(data), `"runners":[{"name":"default","size":1,`) {
		t.Fatalf("runners form lost its runners: %s", data)
	}
	var runnersOut InferenceReplicaSpec
	if err := json.Unmarshal(data, &runnersOut); err != nil {
		t.Fatalf("unmarshal runners form: %v", err)
	}
	if !equality.Semantic.DeepEqual(runners, runnersOut) {
		t.Fatalf("runners form changed in the round trip:\n in  %+v\n out %+v", runners, runnersOut)
	}

	refs := InferenceReplicaSpec{
		Component:  EngineComponent,
		ModelRef:   &ModelRef{Name: "example-model"},
		RuntimeRef: &ServingRuntimeRef{Name: "example-runtime"},
		Runners:    []Runner{},
	}
	data, err = json.Marshal(&refs)
	if err != nil {
		t.Fatalf("marshal refs form: %v", err)
	}
	want := `{"component":"engine","modelRef":{"name":"example-model"},"runtimeRef":{"name":"example-runtime"}}`
	if string(data) != want {
		t.Fatalf("refs form JSON shape changed:\n want %s\n got  %s", want, data)
	}
	var refsOut InferenceReplicaSpec
	if err := json.Unmarshal(data, &refsOut); err != nil {
		t.Fatalf("unmarshal refs form: %v", err)
	}
	if refsOut.Runners != nil {
		t.Fatalf("refs form decoded with runners: %+v", refsOut.Runners)
	}
	refs.Runners = nil
	if !equality.Semantic.DeepEqual(refs, refsOut) {
		t.Fatalf("refs form changed in the round trip:\n in  %+v\n out %+v", refs, refsOut)
	}

	copied := refs.DeepCopy()
	copied.ModelRef.Name = "changed"
	copied.RuntimeRef.Name = "changed"
	if refs.ModelRef.Name != "example-model" || refs.RuntimeRef.Name != "example-runtime" {
		t.Fatal("DeepCopy shares the refs with the original")
	}
}

// columnarStatusFixture exercises every ColumnarV2 field, including a
// non-ascending row order and entries carrying each exceptional record.
func columnarStatusFixture() InferenceReplicaStatus {
	at := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	encoding := InstanceStatusEncodingColumnarV2
	admitted := "0-3,7"
	activeOrdinalOne := "1"
	readySinceIndexes := "0-3"
	exitCode := int32(143)
	return InferenceReplicaStatus{
		Replicas:               5,
		ReadyReplicas:          4,
		CurrentRevision:        "example-engine-2f32f6fe",
		UpdateRevision:         "example-engine-9b1c0d2e",
		InstanceStatusEncoding: &encoding,
		InstanceStatusColumns: &InstanceStatusColumns{
			Members:  "0-3,7",
			RowOrder: []int32{7, 0, 1, 2, 3},
			Phases: []InstanceStatusPhaseGroup{
				{Value: OMENativeInstanceReady, Indexes: "0-3"},
				{Value: OMENativeInstanceUpdating, Indexes: "7"},
			},
			RunningRevisions: []InstanceStatusRevisionGroup{{Value: "example-engine-2f32f6fe", Indexes: "0-3,7"}},
			TargetRevisions:  []InstanceStatusRevisionGroup{{Value: "example-engine-9b1c0d2e", Indexes: "7"}},
			Incarnations: []InstanceStatusIncarnationGroup{
				{Value: -1, Indexes: "2"},
				{Value: 1, Indexes: "0-1"},
				{Value: 2, Indexes: "3,7"},
			},
			PodCounts:          []InstanceStatusCountGroup{{Value: 1, Indexes: "0-3,7"}},
			ServingPodCounts:   []InstanceStatusCountGroup{{Value: 1, Indexes: "0-3"}},
			AvailablePodCounts: []InstanceStatusCountGroup{{Value: 1, Indexes: "0-3"}},
			Admitted:           &admitted,
			ActiveOrdinalOne:   &activeOrdinalOne,
			ReadySinceBase:     &at,
			ReadySinceIndexes:  &readySinceIndexes,
			ReadySinceOffsets:  []int32{0, 11, 22, 3600},
			Entries: []InstanceStatusEntry{
				{
					Index: 3,
					Conditions: []metav1.Condition{{
						Type: "AllPodsReady", Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: at,
					}},
				},
				{
					Index: 7,
					Operation: &InstanceOperation{
						ID: "op-7", Type: InstanceOperationUpdate, Step: "WaitReady",
						StartedAt: at, LastProgressAt: at, Deadline: at, TargetRevision: "example-engine-9b1c0d2e",
					},
					LastFailure: &InstanceTermination{
						PodName: "example-engine-7", ContainerName: "ome-container", Reason: "Error",
						ExitCode: &exitCode, Message: "exit status 143", Time: at,
					},
				},
			},
		},
	}
}

func TestInferenceReplicaStatus_ColumnarV2JSONRoundTrip(t *testing.T) {
	in := columnarStatusFixture()
	data, err := json.Marshal(&in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(data), `"instanceStatuses"`) {
		t.Fatalf("ColumnarV2 status must not carry the dense list: %s", data)
	}

	var out InferenceReplicaStatus
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !equality.Semantic.DeepEqual(in, out) {
		t.Fatalf("round trip changed the status:\n in  %+v\n out %+v", in, out)
	}
	again, err := json.Marshal(&out)
	if err != nil {
		t.Fatalf("second marshal: %v", err)
	}
	if string(again) != string(data) {
		t.Fatalf("second marshal differs:\n first  %s\n second %s", data, again)
	}

	copied := in.DeepCopy()
	if !equality.Semantic.DeepEqual(in, *copied) {
		t.Fatal("DeepCopy changed the status")
	}
	copied.InstanceStatusColumns.Entries[1].LastFailure.PodName = "changed"
	if in.InstanceStatusColumns.Entries[1].LastFailure.PodName != "example-engine-7" {
		t.Fatal("DeepCopy shares nested entry records with the original")
	}
}

// TestInstanceStatusColumns_JSONShape pins the wire keys and their order,
// which the recorded ColumnarV2 sizes depend on.
func TestInstanceStatusColumns_JSONShape(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	admitted := "0-499"
	activeOrdinalOne := "6,43,175"
	exitCode := int32(143)
	columns := InstanceStatusColumns{
		Members:            "0-499",
		Phases:             []InstanceStatusPhaseGroup{{Value: OMENativeInstanceReady, Indexes: "0-499"}},
		RunningRevisions:   []InstanceStatusRevisionGroup{{Value: "example-engine-2f32f6fe", Indexes: "0-499"}},
		Incarnations:       []InstanceStatusIncarnationGroup{{Value: 1, Indexes: "0-8,10-114,116-499"}, {Value: 2, Indexes: "9,115"}},
		PodCounts:          []InstanceStatusCountGroup{{Value: 1, Indexes: "0-499"}},
		ServingPodCounts:   []InstanceStatusCountGroup{{Value: 1, Indexes: "0-499"}},
		AvailablePodCounts: []InstanceStatusCountGroup{{Value: 1, Indexes: "0-499"}},
		Admitted:           &admitted,
		ActiveOrdinalOne:   &activeOrdinalOne,
		ReadySinceBase:     &at,
		ReadySinceIndexes:  &admitted,
		ReadySinceOffsets:  []int32{0, 11},
		Entries: []InstanceStatusEntry{{
			Index:       9,
			LastFailure: &InstanceTermination{PodName: "example-engine-9", ContainerName: "ome-container", Reason: "Error", ExitCode: &exitCode, Time: at},
		}},
	}
	data, err := json.Marshal(&columns)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"members":"0-499",` +
		`"phases":[{"value":"Ready","indexes":"0-499"}],` +
		`"runningRevisions":[{"value":"example-engine-2f32f6fe","indexes":"0-499"}],` +
		`"incarnations":[{"value":1,"indexes":"0-8,10-114,116-499"},{"value":2,"indexes":"9,115"}],` +
		`"podCounts":[{"value":1,"indexes":"0-499"}],` +
		`"servingPodCounts":[{"value":1,"indexes":"0-499"}],` +
		`"availablePodCounts":[{"value":1,"indexes":"0-499"}],` +
		`"admitted":"0-499","activeOrdinalOne":"6,43,175",` +
		`"readySinceBase":"2026-01-02T03:04:05Z","readySinceIndexes":"0-499","readySinceOffsets":[0,11],` +
		`"entries":[{"index":9,"lastFailure":{"podName":"example-engine-9","containerName":"ome-container","reason":"Error","exitCode":143,"time":"2026-01-02T03:04:05Z"}}]}`
	if string(data) != want {
		t.Errorf("InstanceStatusColumns JSON shape changed:\n want %s\n got  %s", want, data)
	}
}

// A DenseV1 status must serialize exactly as before the union existed: the
// marker and columns add no bytes when absent.
func TestInferenceReplicaStatus_DenseV1AddsNoUnionBytes(t *testing.T) {
	status := InferenceReplicaStatus{
		Replicas:         1,
		InstanceStatuses: []OMENativeInstanceStatus{{Index: 0, Phase: OMENativeInstanceReady}},
	}
	data, err := json.Marshal(&status)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"replicas":1,"instanceStatuses":[{"index":0,"phase":"Ready"}]}`
	if string(data) != want {
		t.Errorf("DenseV1 JSON shape changed:\n want %s\n got  %s", want, data)
	}
}

// Typed decoding must keep absent and explicitly empty column fields apart;
// the codec rejects the explicit empty spelling rather than defaulting it.
func TestInstanceStatusColumns_ExplicitEmptyIsDistinguishable(t *testing.T) {
	var absent, explicit InstanceStatusColumns
	if err := json.Unmarshal([]byte(`{"members":"0","phases":[{"value":"Ready","indexes":"0"}]}`), &absent); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := json.Unmarshal([]byte(`{"members":"0","phases":[{"value":"Ready","indexes":"0"}],"rowOrder":[],"entries":[],"admitted":"","readySinceOffsets":[]}`), &explicit); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if absent.RowOrder != nil || absent.Entries != nil || absent.Admitted != nil || absent.ReadySinceOffsets != nil {
		t.Fatalf("absent fields decoded as present: %+v", absent)
	}
	if explicit.RowOrder == nil || len(explicit.RowOrder) != 0 || explicit.Entries == nil || len(explicit.Entries) != 0 || explicit.Admitted == nil || *explicit.Admitted != "" ||
		explicit.ReadySinceOffsets == nil || len(explicit.ReadySinceOffsets) != 0 {
		t.Fatalf("explicit empty fields decoded as absent: %+v", explicit)
	}
}

// The replica schema describes the supported status formats.

// The generated full CRD is the schema a v2-capable manager verifies before
// it starts, so these tests pin the parts of it that the per-Instance
// representation union depends on: the union CEL rules on status, the
// single-value encoding enum, and the typed, atomic, minimum-bounded column
// schema.

func loadInferenceReplicaCRDSchema(t *testing.T, variant string) apiextensionsv1.JSONSchemaProps {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "config", "crd", variant, "ome.io_inferencereplicas.yaml")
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

func TestInferenceReplicaCRD_StatusRepresentationUnionRules(t *testing.T) {
	status := loadInferenceReplicaCRDSchema(t, "full").Properties["status"]

	wantRules := map[string]bool{
		"has(self.instanceStatusEncoding) || !has(self.instanceStatusColumns)":                                  false,
		"!has(self.instanceStatusEncoding) || (has(self.instanceStatusColumns) && !has(self.instanceStatuses))": false,
	}
	for _, rule := range status.XValidations {
		if _, ok := wantRules[rule.Rule]; ok {
			wantRules[rule.Rule] = true
			if rule.Message == "" {
				t.Errorf("union rule %q has no message", rule.Rule)
			}
		}
	}
	for rule, seen := range wantRules {
		if !seen {
			t.Errorf("status schema is missing union rule %q", rule)
		}
	}

	encoding, ok := status.Properties["instanceStatusEncoding"]
	if !ok {
		t.Fatal("status schema is missing instanceStatusEncoding")
	}
	if encoding.Type != "string" || len(encoding.Enum) != 1 || string(encoding.Enum[0].Raw) != `"ColumnarV2"` {
		t.Errorf("instanceStatusEncoding enum = %v, want exactly [\"ColumnarV2\"]", encoding.Enum)
	}

	dense, ok := status.Properties["instanceStatuses"]
	if !ok || dense.XListType == nil || *dense.XListType != "map" {
		t.Errorf("instanceStatuses must remain a list-map keyed by index")
	}
}

func TestInferenceReplicaCRD_ColumnSchema(t *testing.T) {
	status := loadInferenceReplicaCRDSchema(t, "full").Properties["status"]
	columns, ok := status.Properties["instanceStatusColumns"]
	if !ok {
		t.Fatal("status schema is missing instanceStatusColumns")
	}
	if got, want := columns.Required, []string{"members", "phases"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("instanceStatusColumns.required = %v, want %v", got, want)
	}

	assertIndexSetString := func(name string, props apiextensionsv1.JSONSchemaProps) {
		t.Helper()
		if props.Type != "string" {
			t.Errorf("%s type = %q, want string", name, props.Type)
		}
		if props.MinLength == nil || *props.MinLength != 1 {
			t.Errorf("%s minLength = %v, want 1", name, props.MinLength)
		}
		if props.Pattern == "" {
			t.Errorf("%s has no index-set pattern", name)
		}
	}
	assertAtomicList := func(name string, props apiextensionsv1.JSONSchemaProps) {
		t.Helper()
		if props.Type != "array" {
			t.Errorf("%s type = %q, want array", name, props.Type)
		}
		if props.XListType == nil || *props.XListType != "atomic" {
			t.Errorf("%s x-kubernetes-list-type = %v, want atomic", name, props.XListType)
		}
		if props.MinItems == nil || *props.MinItems != 1 {
			t.Errorf("%s minItems = %v, want 1", name, props.MinItems)
		}
	}
	assertGroupItems := func(name string, props apiextensionsv1.JSONSchemaProps, valueType, valueFormat string) apiextensionsv1.JSONSchemaProps {
		t.Helper()
		if props.Items == nil || props.Items.Schema == nil {
			t.Fatalf("%s has no item schema", name)
		}
		item := *props.Items.Schema
		if got := item.Required; len(got) != 2 || got[0] != "indexes" || got[1] != "value" {
			t.Errorf("%s item required = %v, want [indexes value]", name, got)
		}
		assertIndexSetString(name+".indexes", item.Properties["indexes"])
		value := item.Properties["value"]
		if value.Type != valueType || value.Format != valueFormat {
			t.Errorf("%s.value = (%q, %q), want (%q, %q)", name, value.Type, value.Format, valueType, valueFormat)
		}
		return item
	}

	assertIndexSetString("members", columns.Properties["members"])
	assertIndexSetString("admitted", columns.Properties["admitted"])
	assertIndexSetString("activeOrdinalOne", columns.Properties["activeOrdinalOne"])
	assertIndexSetString("readySinceIndexes", columns.Properties["readySinceIndexes"])

	for _, name := range []string{
		"rowOrder", "phases", "runningRevisions", "targetRevisions", "incarnations",
		"podCounts", "servingPodCounts", "availablePodCounts", "readySinceOffsets", "entries",
	} {
		props, ok := columns.Properties[name]
		if !ok {
			t.Errorf("instanceStatusColumns is missing %s", name)
			continue
		}
		assertAtomicList(name, props)
	}

	rowOrder := columns.Properties["rowOrder"]
	if rowOrder.Items == nil || rowOrder.Items.Schema == nil || rowOrder.Items.Schema.Format != "int32" || rowOrder.Items.Schema.Minimum == nil || *rowOrder.Items.Schema.Minimum != 0 {
		t.Error("rowOrder items must be int32 with minimum 0")
	}
	offsets := columns.Properties["readySinceOffsets"]
	if offsets.Items == nil || offsets.Items.Schema == nil || offsets.Items.Schema.Format != "int32" || offsets.Items.Schema.Minimum == nil || *offsets.Items.Schema.Minimum != 0 {
		t.Error("readySinceOffsets items must be int32 with minimum 0")
	}
	if base := columns.Properties["readySinceBase"]; base.Type != "string" || base.Format != "date-time" {
		t.Errorf("readySinceBase = (%q, %q), want a date-time string", base.Type, base.Format)
	}
	if len(columns.XValidations) != 1 || columns.XValidations[0].Rule != "has(self.readySinceBase) == has(self.readySinceIndexes) && has(self.readySinceIndexes) == has(self.readySinceOffsets)" {
		t.Errorf("instanceStatusColumns rules = %v, want the one that keeps the readySince columns together", columns.XValidations)
	}

	phaseItem := assertGroupItems("phases", columns.Properties["phases"], "string", "")
	if got := len(phaseItem.Properties["value"].Enum); got != 8 {
		t.Errorf("phases.value enum has %d values, want the 8 Instance phases", got)
	}
	assertGroupItems("runningRevisions", columns.Properties["runningRevisions"], "string", "")
	assertGroupItems("targetRevisions", columns.Properties["targetRevisions"], "string", "")
	if item := assertGroupItems("incarnations", columns.Properties["incarnations"], "integer", "int64"); len(item.XValidations) != 1 || item.XValidations[0].Rule != "self.value != 0" {
		t.Errorf("incarnations item rules = %v, want the nonzero rule", item.XValidations)
	}
	for _, name := range []string{"podCounts", "servingPodCounts", "availablePodCounts"} {
		item := assertGroupItems(name, columns.Properties[name], "integer", "int32")
		if value := item.Properties["value"]; value.Minimum == nil || *value.Minimum != 1 {
			t.Errorf("%s.value minimum = %v, want 1", name, value.Minimum)
		}
	}

	entries := columns.Properties["entries"]
	if entries.Items == nil || entries.Items.Schema == nil {
		t.Fatal("entries has no item schema")
	}
	entry := *entries.Items.Schema
	if len(entry.Required) != 1 || entry.Required[0] != "index" {
		t.Errorf("entry required = %v, want [index]", entry.Required)
	}
	if index := entry.Properties["index"]; index.Format != "int32" || index.Minimum == nil || *index.Minimum != 0 {
		t.Error("entry index must be int32 with minimum 0")
	}
	if len(entry.XValidations) != 1 || entry.XValidations[0].Rule != "has(self.conditions) || has(self.readySince) || has(self.operation) || has(self.lastFailure) || has(self.announced)" {
		t.Errorf("entry rules = %v, want the nonempty-entry rule", entry.XValidations)
	}
	for _, name := range []string{"conditions", "readySince", "operation", "lastFailure", "announced"} {
		if _, ok := entry.Properties[name]; !ok {
			t.Errorf("entry schema is missing %s", name)
		}
	}
	conditions := entry.Properties["conditions"]
	if conditions.XListType == nil || *conditions.XListType != "map" || len(conditions.XListMapKeys) != 1 || conditions.XListMapKeys[0] != "type" {
		t.Error("entry conditions must remain a list-map keyed by type")
	}
	if conditions.MinItems == nil || *conditions.MinItems != 1 {
		t.Errorf("entry conditions minItems = %v, want 1", conditions.MinItems)
	}
}

// The minimal CRD variant keeps an untyped status, so it carries neither the
// union rules nor the column schema; a v2-capable manager must not accept it.
func TestInferenceReplicaCRD_MinimalVariantKeepsUntypedStatus(t *testing.T) {
	status := loadInferenceReplicaCRDSchema(t, "minimal").Properties["status"]
	if status.XPreserveUnknownFields == nil || !*status.XPreserveUnknownFields {
		t.Fatal("minimal CRD status must preserve unknown fields")
	}
	if len(status.Properties) != 0 || len(status.XValidations) != 0 {
		t.Fatalf("minimal CRD status must be untyped, got %d properties and %d rules", len(status.Properties), len(status.XValidations))
	}
}
