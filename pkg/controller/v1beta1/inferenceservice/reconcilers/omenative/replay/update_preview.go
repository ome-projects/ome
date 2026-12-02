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
	u := ir.Spec.Lifecycle.UpdateStrategy
	if u == nil {
		ir.Spec.Lifecycle.UpdateStrategy = fallback.DeepCopy()
		return true
	}
	if u.Type != "" {
		return false
	}
	u.Type = fallback.Type
	budgets := fallback.RollingUpdate.DeepCopy()
	if u.RollingUpdate == nil {
		u.RollingUpdate = budgets
	} else if budgets != nil {
		if u.RollingUpdate.MaxUnavailable == nil {
			u.RollingUpdate.MaxUnavailable = budgets.MaxUnavailable
		}
		if u.RollingUpdate.MaxSurge == nil {
			u.RollingUpdate.MaxSurge = budgets.MaxSurge
		}
	}
	return true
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

// A later step of the same attempt keeps its original place in the pass.
func (w *updateWrites) read(ir *v1beta1.InferenceReplica) error {
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		return err
	}
	open := make(map[int32]updateAttempt, len(rows))
	for _, row := range rows {
		op := row.Operation
		if op == nil || op.Type != v1beta1.InstanceOperationUpdate || op.Step == types.UpdateStepParked {
			continue
		}
		key := updateAttempt{op.ID, op.TargetRevision, op.StartedAt.Time}
		open[row.Index] = key
		if old, ok := w.open[row.Index]; ok && old == key {
			continue
		}
		switch op.Step {
		case types.UpdateStepSurge, types.UpdateStepDrain, types.UpdateStepInPlace:
			w.starts = append(w.starts, UpdateStart{Index: row.Index, Target: op.TargetRevision, Step: op.Step, Replacement: op.SurgeIndex})
		}
	}
	w.open = open
	return nil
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
		if start.Step != types.UpdateStepDrain || start.Target != target.Name || index != nil && *index != start.Index {
			continue
		}
		for _, pod := range m.pods {
			if pod.index == start.Index && pod.version != m.target {
				return fmt.Errorf("replay: %s instance %d must release its old pods before creating the replacement", m.component, start.Index)
			}
		}
	}
	return nil
}
