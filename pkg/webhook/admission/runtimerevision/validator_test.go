package runtimerevision

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/constants"
)

func newDecoder(t *testing.T) admission.Decoder {
	t.Helper()
	s := runtime.NewScheme()
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	return admission.NewDecoder(s)
}

func encode(t *testing.T, obj *appsv1.ControllerRevision) []byte {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}

// omeRevision returns a baseline OME-owned ControllerRevision suitable
// for cloning + mutating in update-path tests.
func omeRevision() *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cr-srt-llama-pd-abc12345",
			Namespace: "ome",
			Annotations: map[string]string{
				constants.RuntimeRevisionCreatedByKey: constants.RuntimeRevisionCreatedByOMEValue,
			},
			Labels: map[string]string{
				constants.RuntimeRevisionOfLabelKey:   "srt-llama-pd",
				constants.RuntimeRevisionHashLabelKey: "abc12345",
			},
		},
		Data:     runtime.RawExtension{Raw: []byte(`{"k":"v"}`)},
		Revision: 7,
	}
}

func updateReq(t *testing.T, oldObj, newObj *appsv1.ControllerRevision) admission.Request {
	t.Helper()
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: admissionv1.Update,
		OldObject: runtime.RawExtension{Raw: encode(t, oldObj)},
		Object:    runtime.RawExtension{Raw: encode(t, newObj)},
	}}
}

func TestHandle_NonUpdate_PassesThrough(t *testing.T) {
	g := gomega.NewWithT(t)
	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
	}}
	g.Expect(v.Handle(context.Background(), req).Allowed).To(gomega.BeTrue())
}

func TestHandle_UpdateOnNonOMERevision_PassesThrough(t *testing.T) {
	g := gomega.NewWithT(t)
	old := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "sts-foo-1", Namespace: "team-a"},
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: admissionv1.Update,
		OldObject: runtime.RawExtension{Raw: encode(t, old)},
	}}
	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	g.Expect(v.Handle(context.Background(), req).Allowed).To(gomega.BeTrue(),
		"revisions not annotated as OME-created should be ignored")
}

func TestHandle_DataChange_Denied(t *testing.T) {
	g := gomega.NewWithT(t)
	old := omeRevision()
	new := omeRevision()
	new.Data = runtime.RawExtension{Raw: []byte(`{"k":"tampered"}`)}

	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	resp := v.Handle(context.Background(), updateReq(t, old, new))
	g.Expect(resp.Allowed).To(gomega.BeFalse())
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring(".data is immutable"))
}

func TestHandle_LabelChange_Denied(t *testing.T) {
	g := gomega.NewWithT(t)
	old := omeRevision()
	new := omeRevision()
	new.Labels[constants.RuntimeRevisionOfLabelKey] = "srt-other-runtime"

	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	resp := v.Handle(context.Background(), updateReq(t, old, new))
	g.Expect(resp.Allowed).To(gomega.BeFalse())
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring(".labels are immutable"))
}

func TestHandle_RevisionChange_Denied(t *testing.T) {
	g := gomega.NewWithT(t)
	old := omeRevision()
	new := omeRevision()
	new.Revision = 8

	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	resp := v.Handle(context.Background(), updateReq(t, old, new))
	g.Expect(resp.Allowed).To(gomega.BeFalse())
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring(".revision is immutable"))
}

func TestHandle_AnnotationOnlyChange_Allowed(t *testing.T) {
	g := gomega.NewWithT(t)
	old := omeRevision()
	new := omeRevision()
	// This is the path the GC controller relies on: Mark sets
	// ome.io/gc-eligible-since via an annotation update.
	new.Annotations[constants.RuntimeRevisionGCEligibleSinceKey] = "2026-01-01T00:00:00Z"

	v := &ImmutabilityValidator{Decoder: newDecoder(t)}
	resp := v.Handle(context.Background(), updateReq(t, old, new))
	g.Expect(resp.Allowed).To(gomega.BeTrue(),
		"annotation-only updates must be permitted so GC can mark/clear")
}

func TestDecodeFailuresNameTheUnreadableRevision(t *testing.T) {
	var output bytes.Buffer
	previous := log
	log = zap.New(zap.WriteTo(&output), zap.JSONEncoder())
	t.Cleanup(func() { log = previous })

	validator := ImmutabilityValidator{Decoder: newDecoder(t)}
	for _, test := range []struct {
		name    string
		stored  []byte
		message string
	}{
		{"stored", nil, "decode old ControllerRevision"},
		{"proposed", encode(t, omeRevision()), "decode new ControllerRevision"},
	} {
		t.Run(test.name, func(t *testing.T) {
			output.Reset()
			validator.Handle(t.Context(), admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Update,
				OldObject: runtime.RawExtension{Raw: test.stored},
			}})
			var entry struct {
				Level   string `json:"level"`
				Message string `json:"msg"`
				Error   string `json:"error"`
			}
			g := gomega.NewWithT(t)
			g.Expect(json.Unmarshal(output.Bytes(), &entry)).To(gomega.Succeed())
			g.Expect(entry.Level).To(gomega.Equal("error"))
			g.Expect(entry.Message).To(gomega.Equal(test.message))
			g.Expect(entry.Error).To(gomega.Equal("there is no content to decode"))
		})
	}
}

// Runtime revision admission checks which updates a writer may make.

// revisionDocument keeps the exact data bytes and metadata supplied by each request.
func revisionDocument(metadata, data string, number int64) string {
	return fmt.Sprintf(`{"metadata":{%s},"data":%s,"revision":%d}`, metadata, data, number)
}

type revisionUpdateRule struct {
	name          string
	operation     admissionv1.Operation
	old, proposed string
	allowed       bool
	code          int32
	message       string
}

// check compares the admission decision and the full status the operator receives.
func (rule revisionUpdateRule) check(t *testing.T, validator *ImmutabilityValidator) {
	t.Helper()
	request := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: rule.operation,
		OldObject: runtime.RawExtension{Raw: []byte(rule.old)},
		Object:    runtime.RawExtension{Raw: []byte(rule.proposed)},
	}}
	answer := validator.Handle(t.Context(), request)
	g := gomega.NewWithT(t)
	g.Expect(answer.Allowed).To(gomega.Equal(rule.allowed))
	want := &metav1.Status{Code: rule.code, Message: rule.message}
	if rule.code == http.StatusForbidden {
		want.Reason = metav1.StatusReasonForbidden
	}
	g.Expect(answer.Result).To(gomega.Equal(want))
}

// TestControllerRevisionUpdateRules checks which rule answers each request first.
func TestControllerRevisionUpdateRules(t *testing.T) {
	const (
		identity  = `"namespace":"team-a","name":"runtime-1"`
		creator   = `"ome.io/created-by":"ome-controller"`
		owned     = identity + `,"annotations":{` + creator + `}`
		other     = identity + `,"annotations":{"ome.io/created-by":"other"}`
		labels    = `,"labels":{"group":"one","role":"runtime"}`
		data      = `{"a":1,"b":2}`
		reordered = `{"b":2,"a":1}`
		invalid   = `{"revision":"one"}`
		missing   = "there is no content to decode"
		malformed = "json: cannot unmarshal string into Go struct field ControllerRevision.revision of type int64"
		denial    = "ControllerRevision team-a/runtime-1 is owned by OME; "
	)
	saved := revisionDocument(owned, data, 1)
	eligible := fmt.Sprintf(`%s,"annotations":{%s,"ome.io/gc-eligible-since":%q}`, identity, creator, time.Unix(0, 0).UTC().Format(time.RFC3339))
	withCleanup := revisionDocument(eligible, data, 1)
	withFinalizer := revisionDocument(identity+`,"finalizers":["example.com/cleanup"]`, data, 1)
	withLabels := revisionDocument(owned+labels, data, 1)
	labelsReordered := revisionDocument(owned+`,"labels":{"role":"runtime","group":"one"}`, data, 1)
	labelsEdited := revisionDocument(owned+`,"labels":{"group":"two","role":"runtime"}`, data, 1)
	allChanged := revisionDocument(`"namespace":"team-b","name":"runtime-2"`+labels, reordered, 2)
	update := admissionv1.Update
	validator := ImmutabilityValidator{Decoder: newDecoder(t)}

	for _, rule := range []revisionUpdateRule{
		{"create skips decoding", admissionv1.Create, "", invalid, true, http.StatusOK, ""},
		{"delete skips decoding", admissionv1.Delete, invalid, "", true, http.StatusOK, ""},
		{"old decode error comes first", update, invalid, "", false, http.StatusBadRequest, malformed},
		{"missing old revision", update, "", saved, false, http.StatusBadRequest, missing},
		{"unowned revision skips the proposed object", update, `{}`, invalid, true, http.StatusOK, ""},
		{"another creator may change labels", update, revisionDocument(other, data, 1), withLabels, true, http.StatusOK, ""},
		{"missing proposed revision", update, saved, "", false, http.StatusBadRequest, missing},
		{"malformed proposed revision", update, saved, invalid, false, http.StatusBadRequest, malformed},
		{"unchanged revision", update, saved, saved, true, http.StatusOK, ""},
		{"cleanup sets its annotation", update, saved, withCleanup, true, http.StatusOK, ""},
		{"cleanup clears its annotation", update, withCleanup, saved, true, http.StatusOK, ""},
		{"other metadata may change", update, saved, withFinalizer, true, http.StatusOK, ""},
		{"data bytes must match", update, saved, revisionDocument(owned, reordered, 1), false, http.StatusForbidden, denial + ".data is immutable"},
		{"label values must match", update, withLabels, labelsEdited, false, http.StatusForbidden, denial + ".labels are immutable"},
		{"label order may change", update, withLabels, labelsReordered, true, http.StatusOK, ""},
		{"absent and empty labels differ", update, saved, revisionDocument(owned+`,"labels":{}`, data, 1), false, http.StatusForbidden, denial + ".labels are immutable"},
		{"revision number cannot increase", update, saved, revisionDocument(owned, data, 2), false, http.StatusForbidden, denial + ".revision is immutable"},
		{"revision number cannot decrease", update, saved, revisionDocument(owned, data, 0), false, http.StatusForbidden, denial + ".revision is immutable"},
		{"data comes before labels and number", update, saved, allChanged, false, http.StatusForbidden, denial + ".data is immutable"},
		{"labels come before number", update, saved, revisionDocument(owned+labels, data, 2), false, http.StatusForbidden, denial + ".labels are immutable"},
	} {
		t.Run(rule.name, func(t *testing.T) { rule.check(t, &validator) })
	}
}
