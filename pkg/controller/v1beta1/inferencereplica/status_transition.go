package inferencereplica

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
)

// EventReasonInstanceStatusConverted is the Normal event emitted when the
// transition gate rewrote a stored per-Instance status representation.
const EventReasonInstanceStatusConverted = "InstanceStatusConverted"

// reconcileStoredRepresentation is the transition gate for an object whose
// entry read decoded from a representation other than the configured write
// target. It reports whether the gate owns this pass: when it does, the
// caller returns its result without any lifecycle effect.
//
// ColumnarV2 under a DenseV1 target always converts. DenseV1 under a
// ColumnarV2 target builds both candidates from the decoded object and
// converts only when columns are strictly smaller; otherwise nothing is
// written, no conversion is counted, and the pass continues on the dense
// object. Equal logical input always selects the same representation, so
// an unchanged object never alternates.
func (r *Reconciler) reconcileStoredRepresentation(ctx context.Context, log logr.Logger, ir *v1beta1.InferenceReplica, source irstatus.Encoding) (bool, ctrl.Result, error) {
	if source == r.InstanceStatusTarget {
		return false, ctrl.Result{}, nil
	}
	if r.InstanceStatusTarget == irstatus.EncodingColumnarV2 && source == irstatus.EncodingDenseV1 {
		selection, err := irstatus.SelectCandidateStoring(&ir.Status, r.InstanceStatusDecoder.MaxDecodedInstances(), r.ReadySinceForm)
		if err != nil {
			return true, ctrl.Result{}, r.instanceStatusDecodeError(ir, err)
		}
		if selection.Selected == irstatus.EncodingDenseV1 {
			return false, ctrl.Result{}, nil
		}
	}
	result, err := r.convertStoredRepresentation(ctx, log, ir)
	return true, result, err
}

type storedStatusConversion struct {
	from, to  irstatus.Encoding
	instances int
}

// convertStoredRepresentation retries conflicts against the latest rows.
// After a write or a decision to keep the stored form, the next pass resumes reconciliation.
func (r *Reconciler) convertStoredRepresentation(ctx context.Context, log logr.Logger, ir *v1beta1.InferenceReplica) (ctrl.Result, error) {
	key := client.ObjectKeyFromObject(ir)
	writer := r.statusWriter()
	var converted *storedStatusConversion
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh, source, err := r.readReplicaForConversion(ctx, key, ir)
		if fresh == nil {
			return err
		}
		rows := len(fresh.Status.InstanceStatuses)
		err = convertInferenceReplicaStatus(ctx, writer, fresh, source)
		if errors.Is(err, ErrStatusConversionConverged) {
			return nil
		}
		if err == nil {
			converted = &storedStatusConversion{from: source, to: r.InstanceStatusTarget, instances: rows}
		}
		return err
	})
	if err != nil {
		return ctrl.Result{}, r.statusConversionError(ir, err)
	}
	if converted != nil {
		r.reportStatusConversion(log, ir, converted)
	}
	return ctrl.Result{Requeue: true}, nil
}

// readReplicaForConversion returns no replica if the live object was replaced or already uses the target form.
func (r *Reconciler) readReplicaForConversion(ctx context.Context, key client.ObjectKey, ir *v1beta1.InferenceReplica) (*v1beta1.InferenceReplica, irstatus.Encoding, error) {
	fresh := &v1beta1.InferenceReplica{}
	source, err := irstatus.GetDecoded(ctx, r.liveReader(), key, fresh)
	if err != nil {
		return nil, "", err
	}
	if fresh.UID != ir.UID || source == r.InstanceStatusTarget {
		return nil, "", nil
	}
	return fresh, source, nil
}

// statusConversionError ignores deletion, reports unreadable status and keeps the cause of other write or read errors.
func (r *Reconciler) statusConversionError(ir *v1beta1.InferenceReplica, err error) error {
	if apierrors.IsNotFound(err) {
		return nil
	}
	if _, codec := irstatus.ErrorReasonOf(err); codec {
		return r.instanceStatusDecodeError(ir, err)
	}
	return fmt.Errorf("InferenceReplica %s/%s: rewrite stored status as %s: %w", ir.Namespace, ir.Name, r.InstanceStatusTarget, err)
}

// A successful update can return different rows. The log and event describe the rows OME submitted.
func (r *Reconciler) reportStatusConversion(log logr.Logger, ir *v1beta1.InferenceReplica, converted *storedStatusConversion) {
	log.Info("Rewrote the stored per-Instance status representation", "from", converted.from, "to", converted.to, "instances", converted.instances)
	if r.Recorder != nil {
		r.Recorder.Eventf(ir, corev1.EventTypeNormal, EventReasonInstanceStatusConverted,
			"InferenceReplica %s/%s per-Instance status was rewritten from %s to %s (%d Instances); lifecycle reconciliation resumes on the next pass",
			ir.Namespace, ir.Name, converted.from, converted.to, converted.instances)
	}
}
