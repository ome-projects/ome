package isvcreplay_test

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A repair can build the same version as a concurrent update. The replica row says which one owns the pod.
func (w *batchOrderWatch) readAttempts(ir *v1beta1.InferenceReplica, side *batchOrderSide) {
	if ir == nil || (w.taken == nil && len(ir.Status.RetryBlocks) == 0) {
		return
	}
	rows, err := lossRows(ir)
	if err != nil {
		return
	}
	for _, row := range rows {
		promoted, started := batchRowAttempt(row, ir.Status.UpdateRevision, side.target, ir.Status.RetryBlocks)
		if w.taken != nil && w.builtOutsideTheRoll(side, row, ir.Status.UpdateRevision, promoted) {
			if side.otherOperation == nil {
				side.otherOperation = map[int32]bool{}
			}
			side.otherOperation[row.Index] = promoted
			continue
		}
		if w.served[side.component][row.Index] || row.Index >= side.desired || len(ir.Status.RetryBlocks) == 0 || !batchAttemptEnded(row) {
			continue
		}
		if started {
			side.ended++
		}
	}
}

// A repair fills a place once its row runs the target. Fresh updates at other indices still need their partners.
func (w *batchOrderWatch) builtOutsideTheRoll(side *batchOrderSide, row v1beta1.OMENativeInstanceStatus, target string, promoted bool) bool {
	key := instanceKey{side.component, row.Index}
	op := row.Operation
	if op == nil {
		return promoted && w.builtByRepair[key] == target
	}
	if op.Type == v1beta1.InstanceOperationUpdate {
		delete(w.builtByRepair, key)
		// A rollback can keep serving its original pod while the extra pod from the cancelled push leaves.
		inst := side.instances[row.Index]
		stayed := inst.newPods > 0 && inst.newServing == inst.newPods
		return !stayed && op.TargetRevision != "" && op.TargetRevision != target && op.TargetRevision != side.target
	}
	if promoted || (target != "" && (op.TargetRevision == target || op.TargetRevision == side.target)) {
		w.builtByRepair[key] = target
	}
	return true
}

// A repair already running the target occupies a place before the pass starts.
// The replica's update on another index confirms that OME really opened the later batch.
func (w *batchOrderWatch) updateAfterRepair(view replay.TickView, side *batchOrderSide, index int32) bool {
	if len(side.otherOperation) == 0 || !w.hasBefore {
		return false
	}
	c := side.component
	before, now := w.before.Replicas[c], view.Replicas[c]
	if before == nil || now == nil || before.Status.UpdateRevision != now.Status.UpdateRevision {
		return false
	}
	oldRows, err := lossRows(before)
	if err != nil {
		return false
	}
	target := now.Status.UpdateRevision
	repairRan := slices.ContainsFunc(oldRows, func(row v1beta1.OMENativeInstanceStatus) bool {
		promoted, _ := batchRowAttempt(row, target, side.target, nil)
		return row.Index < min(side.desired, w.atPush[c]) && side.otherOperation[row.Index] && promoted
	})
	if !repairRan {
		return false
	}
	opened := func(row v1beta1.OMENativeInstanceStatus) bool {
		op := row.Operation
		return row.Index == index && op != nil && op.Type == v1beta1.InstanceOperationUpdate && !batchAttemptEnded(row) && (op.TargetRevision == target || op.TargetRevision == side.target)
	}
	rows, err := lossRows(now)
	return err == nil && slices.ContainsFunc(rows, opened) && !slices.ContainsFunc(oldRows, opened)
}

// filedMove is the request the operator filed: the side, the
// source and the request's id on the annotation.
type filedMove struct {
	side     v1beta1.ComponentType
	instance int32
	uuid     string
	fromNode string
}

// A walk files one move. Its service annotation identifies it until the replica publishes the
// matching record.
func readFiledMove(view *replay.TickView) (filedMove, *v1beta1.MigrationStatus, bool) {
	for _, c := range v1beta1.RoleTypes() {
		ir := view.Replicas[c]
		if ir == nil {
			continue
		}
		for i := range ir.Status.Migrations {
			if move := &ir.Status.Migrations[i]; move.Trigger == v1beta1.MigrationTriggerManual {
				return filedMove{side: c, instance: move.SourceInstance, uuid: move.RequestUUID, fromNode: move.FromNode}, move, true
			}
		}
	}
	if view.Service == nil {
		return filedMove{}, nil, false
	}
	keys := make([]string, 0, 1)
	for key := range view.Service.Annotations {
		if audit.ExtractRequestUUID(key) != "" {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return filedMove{}, nil, false
	}
	slices.Sort(keys)
	body, err := audit.ParseMigrationRequest(view.Service.Annotations[keys[0]])
	if err != nil {
		return filedMove{}, nil, false
	}
	return filedMove{
		side: v1beta1.ComponentType(body.Component), instance: body.Instance,
		uuid: audit.ExtractRequestUUID(keys[0]), fromNode: body.FromNode,
	}, nil, true
}

// The allocation time separates the source pods from their copies when both use the same
// Instance index.
func movePods(pods []*corev1.Pod, source, surge int32, surgeBorn bool, allocatedAt metav1.Time) (sources, copies []*corev1.Pod) {
	for _, pod := range pods {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			continue
		}
		born := pod.CreationTimestamp.Time
		switch {
		case index == source && (!surgeBorn || born.Before(allocatedAt.Time)):
			sources = append(sources, pod)
		case surgeBorn && index == surge && !born.Before(allocatedAt.Time):
			copies = append(copies, pod)
		}
	}
	return sources, copies
}

// moveCopy is the filed move on one side with its source
// and copy pods, once OME has allocated the copy its index.
func moveCopy(view replay.TickView, c v1beta1.ComponentType) (*v1beta1.MigrationStatus, []*corev1.Pod, []*corev1.Pod, bool) {
	filed, record, found := readFiledMove(&view)
	if !found || record == nil || filed.side != c || record.SurgeInstance == nil || record.AllocatedAt == nil ||
		*record.SurgeInstance == record.SourceInstance {
		return nil, nil, nil, false
	}
	sources, copies := movePods(view.Pods[c], record.SourceInstance, *record.SurgeInstance, true, *record.AllocatedAt)
	return record, sources, copies, true
}

// The watch keeps the last rows it could read for a component.
type moveBatchRows struct {
	uuid                              string
	sourceKept, sourceOther, copyKept bool
}

func (w *batchOrderWatch) readMoveRows(ir *v1beta1.InferenceReplica, record *v1beta1.MigrationStatus) moveBatchRows {
	if record.RequestUUID != w.moveRows.uuid {
		w.moveRows = moveBatchRows{uuid: record.RequestUUID, sourceKept: true}
	}
	rows, err := lossRows(ir)
	if err != nil || len(rows) == 0 {
		return w.moveRows
	}
	picture := moveBatchRows{uuid: record.RequestUUID}
	for _, row := range rows {
		kept := row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationDelete
		switch row.Index {
		case record.SourceInstance:
			picture.sourceKept = kept
			picture.sourceOther = row.Operation != nil && row.Operation.Type != v1beta1.InstanceOperationUpdate
		case *record.SurgeInstance:
			picture.copyKept = kept
		}
	}
	w.moveRows = picture
	return picture
}

// A batch counts starts on rows the replica keeps. A kept copy can count once it serves the new version.
func (w *batchOrderWatch) readMoveBatch(view replay.TickView, side *batchOrderSide) {
	record, _, _, found := moveCopy(view, side.component)
	if !found || record.SourceInstance < 0 || record.SourceInstance >= side.desired {
		return
	}
	rows := w.readMoveRows(view.Replicas[side.component], record)
	source, surge := record.SourceInstance, *record.SurgeInstance
	if !rows.sourceKept || rows.sourceOther {
		if side.otherOperation == nil {
			side.otherOperation = map[int32]bool{}
		}
		side.otherOperation[source] = false
	}
	served := w.served[side.component]
	if !rows.sourceKept && served[source] {
		side.serving--
	}
	if rows.copyKept && surge >= side.desired && served[surge] {
		side.serving++
	}
}

func batchPeerHeld(ir *v1beta1.InferenceReplica, kind batchOrderKind) bool {
	h := ir.Status.RolloutHold
	if h == nil || h.Gate != v1beta1.RolloutHoldGatePairing || h.Target != "" && h.Target != ir.Status.UpdateRevision || ir.Spec.PairingProtocol == nil ||
		!strings.HasPrefix(h.Reason, fmt.Sprintf("pairing protocol transition to %q:", *ir.Spec.PairingProtocol)) {
		return false
	}
	rows := twinLogicalRows(ir)
	open := false
	for _, row := range rows {
		op := row.Operation
		// A row's published phase can read Ready while the old pod still serves.
		if op == nil || op.Step == workload.UpdateStepParked || row.Phase == v1beta1.OMENativeInstanceFailed {
			continue
		}
		if op.Type != v1beta1.InstanceOperationUpdate || op.Step != workload.UpdateStepSurge || op.SurgeIndex != nil || row.ServingPodCount < 2 {
			return false
		}
		open = true
	}
	return rows != nil && (open || kind == batchOrderRebuilds)
}

// An unreadable replica cannot supply rows for a reading.
func twinLogicalRows(ir *v1beta1.InferenceReplica) []v1beta1.OMENativeInstanceStatus {
	if ir == nil {
		return nil
	}
	rows, err := lossRows(ir)
	if err != nil {
		return nil
	}
	return rows
}
