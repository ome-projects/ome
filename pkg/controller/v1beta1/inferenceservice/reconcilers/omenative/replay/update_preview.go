package replay

import (
	"context"
	"fmt"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// UpdatePreviewOptions supplies the workload settings of a walk whose template omits them.
type UpdatePreviewOptions struct {
	Component v1beta1.ComponentType
	Strategy  *v1beta1.UpdateStrategy
}

// UpdateStart identifies one update the controller wrote, in the order each Instance started.
type UpdateStart struct {
	Index        int32
	Target, Step string
	Replacement  *int32
}

// UpdatePreview contains one pass's new updates and any hold the replica published for the component.
type UpdatePreview struct {
	Target string
	Starts []UpdateStart
	Hold   *v1beta1.RolloutHold
}

func (d *driver) previewUpdates(ctx context.Context, ir *v1beta1.InferenceReplica, opts *UpdatePreviewOptions) (*UpdatePreview, error) {
	cl, err := d.consultClient(ctx)
	if err != nil {
		return nil, err
	}
	copy := &v1beta1.InferenceReplica{}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(ir), copy); err != nil {
		return nil, err
	}
	if supplyPreviewStrategy(copy, opts.Strategy) {
		if err := cl.Update(ctx, copy); err != nil {
			return nil, err
		}
	}
	watch := updateWrites{}
	if err := watch.read(copy); err != nil {
		return nil, err
	}
	watch.starts = nil
	record := interceptor.NewClient(cl, interceptor.Funcs{SubResourceUpdate: watch.write})
	pass, err := d.runReplicaPass(ctx, ir, record, nil)
	if err != nil {
		return nil, err
	}
	return &UpdatePreview{Target: pass.status.UpdateRevision, Starts: watch.starts, Hold: pass.status.RolloutHold}, nil
}

// The walk can supply a missing strategy while the replica keeps its other lifecycle settings.
func supplyPreviewStrategy(ir *v1beta1.InferenceReplica, fallback *v1beta1.UpdateStrategy) bool {
	if fallback == nil {
		return false
	}
	if ir.Spec.Lifecycle == nil {
		ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{}
	}
	strategy := ir.Spec.Lifecycle.UpdateStrategy
	if strategy == nil {
		ir.Spec.Lifecycle.UpdateStrategy = fallback.DeepCopy()
		return true
	}
	if strategy.Type != "" {
		return false
	}
	strategy.Type = fallback.Type
	supplyPreviewLimits(strategy, fallback.RollingUpdate)
	return true
}

// A missing rolling update inherits the whole block. An existing block inherits only its missing limits.
func supplyPreviewLimits(strategy *v1beta1.UpdateStrategy, fallback *v1beta1.RollingUpdate) {
	limits := fallback.DeepCopy()
	current := strategy.RollingUpdate
	if current == nil {
		strategy.RollingUpdate = limits
		return
	}
	if limits == nil {
		return
	}
	if current.MaxUnavailable == nil {
		current.MaxUnavailable = limits.MaxUnavailable
	}
	if current.MaxSurge == nil {
		current.MaxSurge = limits.MaxSurge
	}
}

type updateAttempt struct {
	id, target string
	started    time.Time
}

type updateWrites struct {
	open   map[int32]updateAttempt
	starts []UpdateStart
}

func (w *updateWrites) write(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := cl.SubResource(sub).Update(ctx, obj, opts...); err != nil {
		return err
	}
	if ir, ok := obj.(*v1beta1.InferenceReplica); ok && sub == "status" {
		return w.read(ir)
	}
	return nil
}

// Each status write replaces the open attempts and adds any new starts in row order.
func (w *updateWrites) read(ir *v1beta1.InferenceReplica) error {
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		return err
	}
	open := make(map[int32]updateAttempt, len(rows))
	for _, row := range rows {
		operation := row.Operation
		if !isOpenUpdate(operation) {
			continue
		}
		attempt := updateAttempt{operation.ID, operation.TargetRevision, operation.StartedAt.Time}
		open[row.Index] = attempt
		w.recordNewStart(row.Index, attempt, operation)
	}
	w.open = open
	return nil
}

// The preview tracks the saved update step even when the instance has failed.
func isOpenUpdate(operation *v1beta1.InstanceOperation) bool {
	if operation == nil || operation.Type != v1beta1.InstanceOperationUpdate {
		return false
	}
	return operation.Step != types.UpdateStepParked
}

// Only a newly observed attempt at a starting step adds to the list.
func (w *updateWrites) recordNewStart(index int32, attempt updateAttempt, operation *v1beta1.InstanceOperation) {
	if previous, ok := w.open[index]; ok && previous == attempt {
		return
	}
	switch operation.Step {
	case types.UpdateStepSurge, types.UpdateStepDrain, types.UpdateStepInPlace:
		w.starts = append(w.starts, UpdateStart{
			Index: index, Target: operation.TargetRevision, Step: operation.Step, Replacement: operation.SurgeIndex,
		})
	}
}

// A drain-first update creates its replacement after the old pods have left.
func (d *driver) checkDrainBeforePodCreation(m *member, index *int32) error {
	if d.opts.UpdatePreview == nil || d.opts.UpdatePreview.Component != m.component {
		return nil
	}
	target := m.revisions[m.target]
	if target == nil {
		return nil
	}
	for _, start := range d.previewStarts {
		if start.matchesDrain(target.Name, index) && m.hasPodOnOtherVersion(start.Index) {
			return fmt.Errorf("replay: %s instance %d must release its old pods before creating the replacement", m.component, start.Index)
		}
	}
	return nil
}

// An event without an instance index checks every drain for the target revision.
func (start UpdateStart) matchesDrain(target string, index *int32) bool {
	if start.Step != types.UpdateStepDrain || start.Target != target {
		return false
	}
	return index == nil || *index == start.Index
}

// One remaining pod on another version prevents the instance from creating its replacement.
func (m *member) hasPodOnOtherVersion(index int32) bool {
	for _, pod := range m.pods {
		if pod.index == index && pod.version != m.target {
			return true
		}
	}
	return false
}
