package inferencereplica

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// consumeReleaseHeldRequest removes the annotation after answering the request.
// If the replica is read again after a successful release, the held block is already gone.
func (r *Reconciler) consumeReleaseHeldRequest(ctx context.Context, log logr.Logger, ir *v1beta1.InferenceReplica, parent *v1beta1.InferenceService, retryBlockHistoryLimit *int32) (requeue bool, err error) {
	requested, present := ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey]
	if !present {
		return false, nil
	}

	outcome := decideRetryBlockRelease(ir.Status.RetryBlocks, requested)
	if err := r.writeRetryBlockRelease(ctx, ir, outcome, retryBlockHistoryLimit); err != nil {
		return false, err
	}
	r.recordRetryBlockRelease(log, ir, parent, outcome)

	key := client.ObjectKeyFromObject(ir)
	return r.acknowledgeRequest(ctx, ir, "release-held annotation", func(ctx context.Context) (client.Object, error) {
		fresh := &v1beta1.InferenceReplica{}
		return fresh, r.APIReader.Get(ctx, key, fresh)
	}, constants.ReleaseHeldRevisionAnnotationKey)
}

type retryBlockReleaseAction int

const (
	skipMissingBlock retryBlockReleaseAction = iota
	keepNonHeldBlock
	removeHeldBlock
)

type retryBlockRelease struct {
	action   retryBlockReleaseAction
	revision string
	state    v1beta1.RetryBlockState
}

// decideRetryBlockRelease uses the full revision from a matching block and keeps the operator's value for an unknown revision.
func decideRetryBlockRelease(blocks []v1beta1.RetryBlock, requested string) retryBlockRelease {
	block := findRetryBlockByRevisionOrHash(blocks, requested)
	if block == nil {
		return retryBlockRelease{action: skipMissingBlock, revision: requested}
	}
	if block.State == v1beta1.RetryBlockHeld {
		return retryBlockRelease{action: removeHeldBlock, revision: block.TargetRevision}
	}
	return retryBlockRelease{action: keepNonHeldBlock, revision: block.TargetRevision, state: block.State}
}

// writeRetryBlockRelease removes the matched held block and applies the configured history limit in the same status write.
func (r *Reconciler) writeRetryBlockRelease(ctx context.Context, ir *v1beta1.InferenceReplica, outcome retryBlockRelease, historyLimit *int32) error {
	if outcome.action != removeHeldBlock {
		return nil
	}
	mutate := buildMutateRetryBlock(r.statusWriter(), r.liveReader(), ir, historyLimit)
	err := mutate(ctx, outcome.revision, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})
	if err != nil {
		return fmt.Errorf("release Held retry block (rev=%s): %w", outcome.revision, err)
	}
	return nil
}

// recordRetryBlockRelease reports the answer on the parent service when available, or on the replica itself.
func (r *Reconciler) recordRetryBlockRelease(log logr.Logger, ir *v1beta1.InferenceReplica, parent *v1beta1.InferenceService, outcome retryBlockRelease) {
	target := client.Object(ir)
	if parent != nil {
		target = parent
	}
	const prefix = "InferenceReplica %s/%s component=%s: "
	switch outcome.action {
	case skipMissingBlock:
		log.Info("RetryBlock release requested for a revision with no block; consuming as no-op", "revision", outcome.revision)
		workloadtypes.RecordNormal(r.Recorder, target, workloadtypes.EventReasonRetryBlockReleaseSkipped,
			prefix+"release requested for revision %q but no retryBlock exists for it; nothing to release",
			ir.Namespace, ir.Name, ir.Spec.Component, outcome.revision)
	case keepNonHeldBlock:
		log.Info("RetryBlock release requested for a non-Held block; consuming as no-op", "revision", outcome.revision, "state", outcome.state)
		workloadtypes.RecordNormal(r.Recorder, target, workloadtypes.EventReasonRetryBlockReleaseSkipped,
			prefix+"retryBlock for revision %s is %s, not Held; nothing to release",
			ir.Namespace, ir.Name, ir.Spec.Component, outcome.revision, outcome.state)
	case removeHeldBlock:
		log.Info("Held RetryBlock released at operator request", "revision", outcome.revision)
		workloadtypes.RecordNormal(r.Recorder, target, workloadtypes.EventReasonRetryBlockReleased,
			prefix+"Held retryBlock for revision %s removed at operator request (%s annotation)",
			ir.Namespace, ir.Name, ir.Spec.Component, outcome.revision, constants.ReleaseHeldRevisionAnnotationKey)
	}
}

// findRetryBlockByRevisionOrHash returns the first block whose full revision name or trailing hash matches a nonempty request.
func findRetryBlockByRevisionOrHash(blocks []v1beta1.RetryBlock, val string) *v1beta1.RetryBlock {
	if val == "" {
		return nil
	}
	for i := range blocks {
		if blocks[i].TargetRevision == val || query.RevisionFromName(blocks[i].TargetRevision).Hash() == val {
			return &blocks[i]
		}
	}
	return nil
}
