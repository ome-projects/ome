// Package runtimerevision protects the runtime history that OME stores in ControllerRevisions.
// Cleanup can edit annotations, and Kubernetes can update owner references and finalizers.
package runtimerevision

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"reflect"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/constants"
)

// +kubebuilder:webhook:verbs=update,path=/validate-apps-v1-controllerrevision,mutating=false,failurePolicy=fail,groups="apps",resources=controllerrevisions,versions=v1,name=controllerrevision-immutability.ome-webhook-server.validator,sideEffects=None,admissionReviewVersions=v1

var log = logf.Log.WithName("controllerrevision-immutability")

type ImmutabilityValidator struct {
	Decoder admission.Decoder
}

// Handle checks who created the stored revision before reading the proposed update.
func (v *ImmutabilityValidator) Handle(_ context.Context, request admission.Request) admission.Response {
	if request.Operation != admissionv1.Update {
		return admission.Allowed("")
	}
	var stored appsv1.ControllerRevision
	if err := v.Decoder.DecodeRaw(request.OldObject, &stored); err != nil {
		log.Error(err, "decode old ControllerRevision")
		return admission.Errored(http.StatusBadRequest, err)
	}
	if !isRuntimeRevision(&stored) {
		return admission.Allowed("")
	}
	var proposed appsv1.ControllerRevision
	if err := v.Decoder.Decode(request, &proposed); err != nil {
		log.Error(err, "decode new ControllerRevision")
		return admission.Errored(http.StatusBadRequest, err)
	}
	return validateRevisionUpdate(&stored, &proposed)
}

// isRuntimeRevision identifies runtime history by the creator annotation OME writes.
func isRuntimeRevision(stored *appsv1.ControllerRevision) bool {
	return stored.Annotations[constants.RuntimeRevisionCreatedByKey] == constants.RuntimeRevisionCreatedByOMEValue
}

// validateRevisionUpdate reports the first change to the runtime data, its identifying labels or the revision number.
func validateRevisionUpdate(stored, proposed *appsv1.ControllerRevision) admission.Response {
	var reason string
	switch {
	case !bytes.Equal(stored.Data.Raw, proposed.Data.Raw):
		reason = ".data is immutable"
	case !reflect.DeepEqual(stored.Labels, proposed.Labels):
		reason = ".labels are immutable"
	case stored.Revision != proposed.Revision:
		reason = ".revision is immutable"
	default:
		return admission.Allowed("")
	}
	return admission.Denied(fmt.Sprintf("ControllerRevision %s/%s is owned by OME; %s", stored.Namespace, stored.Name, reason))
}
