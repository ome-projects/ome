package isvcreplay_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// batchOrderCase is what a walk's case declares and its scenario does not
// carry. A scenario states the two counts, the rollout group with its
// budgets and its ratio tolerance. It states neither how a side rolls nor
// the operator's prefill/decode settings. Both size a batch.
//
// A scenario may declare a side's update strategy, and the replica then
// carries it. Where it declares none, the row of the walk's gate probe
// keeps the case's strategy and own budget. The probe writes them on its
// copy of the replica. It asks the production update gate about every
// start the walk stages, so a row with a wrong budget fails that probe.
// The reading takes each side from the replica first and from that row
// second, and the operator's settings from the row. It adds no row and no
// number of its own. A walk with neither states no case, and the reading
// sizes no batch on it.
type batchOrderCase struct {
	sides map[v1beta1.ComponentType]referenceShapeSide
	rules coordination.GroupDefaults
}

// batchOrderCases lists the case of every walk a gate probe of the lane
// reads, by walk. A probe that asks the gate with no operator settings
// states the settings as off. The pairing matrix asks the gate under the
// chart's settings, so its walks state those. Its rows state no side here:
// the reading takes a side of such a walk from its scenario alone.
var batchOrderCases = sync.OnceValue(func() map[string]batchOrderCase {
	cases := map[string]batchOrderCase{}
	state := func(walk string, shape referenceShape, rules coordination.GroupDefaults) {
		if _, stated := cases[walk]; !stated {
			cases[walk] = batchOrderCase{sides: shape.sides, rules: rules}
		}
	}
	for _, walk := range batchStepWalks {
		state(walk.name, walk.shape, batchStepRules)
	}
	for _, walk := range keepRatioWalks {
		state(walk.name, walk.shape, walk.rules)
	}
	for _, walk := range budgetEditWalks {
		state(walk.name, walk.shape, walk.rules)
	}
	// Mid-roll walks state their rules too, so the reading asks the gate
	// under the same operator settings their probe holds them to.
	for _, walk := range midRollWalksGenPDGroupEdits {
		state(walk.name, walk.shape, walk.rules)
	}
	for _, walk := range referenceShapeWalks {
		state(walk.name, walk.shape, walk.shape.rules)
	}
	for _, walk := range groupPolicyFaultWalks {
		state(walk.name, walk.shape, walk.shape.rules)
	}
	for _, walk := range nodeFaultServiceWalks {
		if !walk.canary {
			state(walk.name, walk.shape(), coordination.GroupDefaults{})
		}
	}
	for walk, shape := range referenceShapeScenarios {
		state(walk, shape, coordination.GroupDefaults{})
	}
	for _, walk := range pairingMatrixWalks {
		state(walk.scenario, referenceShape{}, chartRules())
	}
	for _, walk := range genPdBatchGateWalks {
		state(walk.name, walk.shape, chartRules())
	}
	state(pausedRollScenario, referenceShape{}, pausedRollShape.defaults)
	return cases
})

// side is how one side rolls: the strategy its replica declares, else the
// one the walk's gate probe states. False when neither says.
func (k batchOrderCase) side(ir *v1beta1.InferenceReplica, c v1beta1.ComponentType) (referenceShapeSide, bool) {
	if declared, ok := batchOrderDeclared(ir); ok {
		return declared, true
	}
	side, stated := k.sides[c]
	return side, stated
}

// batchOrderDeclared is how a side rolls as its replica declares it: the
// strategy, and the budget of the kind that strategy steps in. False when
// the replica names no strategy.
func batchOrderDeclared(ir *v1beta1.InferenceReplica) (referenceShapeSide, bool) {
	lifecycle := ir.Spec.Lifecycle
	if lifecycle == nil || lifecycle.UpdateStrategy == nil || lifecycle.UpdateStrategy.Type == "" {
		return referenceShapeSide{}, false
	}
	declared := referenceShapeSide{strategy: workloadtypes.UpdateStrategyType(lifecycle.UpdateStrategy.Type)}
	rolling := lifecycle.UpdateStrategy.RollingUpdate
	if rolling == nil {
		return declared, true
	}
	budget := rolling.MaxUnavailable
	if declared.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		budget = rolling.MaxSurge
	}
	if budget != nil {
		declared.budget = *budget
	}
	return declared, true
}

// batchOrderStep is the kind of a side's step and its size: the side's own
// budget of that kind capped by the group's, never under one. A side that
// names no budget of its own takes the group's.
func batchOrderStep(side referenceShapeSide, pacing v1beta1.CoordinationPacing, desired int32) (batchOrderKind, int32) {
	var kind batchOrderKind
	var step int32
	switch side.strategy {
	case workloadtypes.UpdateStrategySurgeThenDrain, "":
		kind, step = batchOrderSurges, coordination.MaxSurgeBudget(pacing, desired)
	case workloadtypes.UpdateStrategyRecreatePod:
		kind, step = batchOrderRebuilds, coordination.MaxUnavailableBudget(pacing, desired)
	default:
		return batchOrderNoStep, 0
	}
	if own, err := intstr.GetScaledValueFromIntOrPercent(&side.budget, int(desired), true); err == nil && own > 0 {
		step = min(step, int32(own))
	}
	return kind, max(step, 1)
}

// A leader and its workers rebuild together. The ratio rule also batches a pairing member that patches one pod.
func pairsByDraining(side referenceShapeSide, ir *v1beta1.InferenceReplica, rules coordination.GroupDefaults) bool {
	inPlace := side.strategy == workloadtypes.UpdateStrategyInPlaceIfPossible || side.strategy == workloadtypes.UpdateStrategyInPlaceOnly
	return inPlace && (multiPodSide(ir) || rules.PrefillDecode.KeepRatio)
}

// batchOrderBudget says the group's two budgets in a few words, so that two
// ticks can be compared.
func batchOrderBudget(pacing v1beta1.CoordinationPacing) string {
	word := func(budget *intstr.IntOrString) string {
		if budget == nil {
			return "none"
		}
		return budget.String()
	}
	return "maxSurge " + word(pacing.MaxSurge) + ", maxUnavailable " + word(pacing.MaxUnavailable)
}

// size gives each side its kind of step, its step and the count it has
// started after each batch. Under the operator's ratio rule the two sides'
// batches are planned together to the group's tolerance, else to the
// operator's default. False when the walk does not state how a side rolls.
func (k batchOrderCase) size(view replay.TickView, sides []*batchOrderSide, group batchOrderGroup) bool {
	for _, side := range sides {
		declared, stated := k.side(view.Replicas[side.component], side.component)
		if !stated {
			return false
		}
		// A router compares its update method with the way each pairing member takes a batch.
		if group.router && pairsByDraining(declared, view.Replicas[side.component], k.rules) {
			declared.strategy = workloadtypes.UpdateStrategyRecreatePod
		}
		side.kind, side.step = batchOrderStep(declared, group.pacing, side.desired)
	}
	tolerance := group.tolerance
	if tolerance == nil {
		tolerance = k.rules.RatioTolerancePercent
	}
	prefill, decode := sides[0], sides[1]
	prefill.marks, decode.marks = batchOrderPairMarks(prefill.desired, decode.desired, prefill.step, decode.step, tolerance, k.rules.PrefillDecode.KeepRatio)
	return true
}

func batchOrderPairMarks(prefill, decode, prefillStep, decodeStep int32, tolerance *int32, keep bool) ([]int32, []int32) {
	if keep && tolerance != nil && prefillStep > 0 && decodeStep > 0 {
		return batchOrderPairedPlan(prefill, decode, prefillStep, decodeStep, *tolerance)
	}
	return batchOrderOwnMarks(prefill, prefillStep), batchOrderOwnMarks(decode, decodeStep)
}

// batchOrderGate asks the production update gate whether a side may start
// one more Instance on a tick's picture. taken is how many starts the same
// pass has already made. asked is false when the gate could not be asked.
// gate names the layer that held the start, and reason says why.
type batchOrderGate func(view replay.TickView, kase batchOrderCase, c v1beta1.ComponentType, taken int32) (admitted bool, gate v1beta1.RolloutHoldGate, reason string, asked bool)

// batchOrderScheme is the scheme of the objects the gate reads.
var batchOrderScheme = sync.OnceValues(func() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	return scheme, nil
})

// asDeclared is a replica as the gate must read it: with the strategy and
// the own budget the case declares for the side, where the replica itself
// declares none.
func (k batchOrderCase) asDeclared(ir *v1beta1.InferenceReplica, c v1beta1.ComponentType) *v1beta1.InferenceReplica {
	replica := ir.DeepCopy()
	side, stated := k.sides[c]
	if !stated || (replica.Spec.Lifecycle != nil && replica.Spec.Lifecycle.UpdateStrategy != nil && replica.Spec.Lifecycle.UpdateStrategy.Type != "") {
		return replica
	}
	rolling := &v1beta1.RollingUpdate{MaxUnavailable: &side.budget}
	if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		rolling = &v1beta1.RollingUpdate{MaxSurge: &side.budget}
	}
	replica.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyType(side.strategy), RollingUpdate: rolling}}
	return replica
}

// batchOrderGateObjects lists what the gate reads on one tick: the service,
// every replica as its case declares it, and every pod. It adds a revision
// object for every revision the replay minted or a replica names.
func batchOrderGateObjects(view replay.TickView, kase batchOrderCase) []client.Object {
	objects := []client.Object{view.Service.DeepCopy()}
	minted := map[string]bool{}
	for _, revision := range view.Revisions {
		minted[revision.Name] = true
		objects = append(objects, revision.DeepCopy())
	}
	for c, ir := range view.Replicas {
		objects = append(objects, kase.asDeclared(ir, c))
		for _, pod := range view.Pods[c] {
			objects = append(objects, podForGateRead(pod))
		}
		for _, name := range []string{ir.Status.CurrentRevision, ir.Status.UpdateRevision} {
			if name == "" || minted[name] {
				continue
			}
			minted[name] = true
			objects = append(objects, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: ir.Namespace, Name: name}})
		}
	}
	return objects
}

// A finalizer keeps a deleting pod in the read-only snapshot until the walk removes it.
func podForGateRead(pod *corev1.Pod) *corev1.Pod {
	listed := pod.DeepCopy()
	if listed.DeletionTimestamp != nil && len(listed.Finalizers) == 0 {
		listed.Finalizers = []string{metav1.FinalizerDeleteDependents}
	}
	return listed
}

func TestBatchGateCountsServingPodsDuringGrace(t *testing.T) {
	const walk = "prefill-decode-two-two-staged-loss-roll-breaks-ratio-past-the-loss"
	side := v1beta1.EngineComponent
	seen := false
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick != 3 {
			return
		}
		seen = true
		scheme, err := batchOrderScheme()
		if err != nil {
			t.Fatal(err)
		}
		api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(batchOrderGateObjects(view, batchOrderCase{})...).Build()
		total, serving, _, listed, err := coordination.ObservePerRevisionPods(t.Context(), api, view.Service, []v1beta1.ComponentType{side}, false)
		if err != nil {
			t.Fatal(err)
		}
		old := batchOrderHash(view.Replicas[side].Status.CurrentRevision)
		if total[side][old] != 2 || serving[side][old] != 1 {
			t.Errorf("during deletion the gate lists %d old prefill pods and counts %d serving, want 2 listed and 1 serving", total[side][old], serving[side][old])
		}
		at := slices.IndexFunc(view.Pods[side], func(p *corev1.Pod) bool { return p.DeletionTimestamp != nil })
		if at < 0 {
			t.Fatal("the recorded pass has no deleting prefill")
		}
		want := view.Pods[side][at]
		if !slices.ContainsFunc(listed[side], func(p *corev1.Pod) bool {
			return p.UID == want.UID && p.DeletionTimestamp.Equal(want.DeletionTimestamp) &&
				p.DeletionGracePeriodSeconds != nil && *p.DeletionGracePeriodSeconds == 60
		}) {
			t.Error("the gate needs the same pod and deletion deadline with 60 seconds of grace")
		}
	})
	if !seen {
		t.Fatal("the walk did not reach the delete")
	}
}

// batchOrderAskTheGate asks the production update gate about one more start
// of a side, under the settings and the strategy the walk's case declares.
// The engine tells the gate how many starts its pass has already made: as
// surges for a side that surges, as Instances taken down for any other.
func batchOrderAskTheGate(view replay.TickView, kase batchOrderCase, c v1beta1.ComponentType, taken int32) (admitted bool, gate v1beta1.RolloutHoldGate, reason string, asked bool) {
	ir := view.Replicas[c]
	scheme, err := batchOrderScheme()
	if ir == nil || err != nil || view.Service == nil {
		return false, "", "", false
	}
	side, stated := kase.side(ir, c)
	if !stated {
		return false, "", "", false
	}
	reads := fake.NewClientBuilder().WithScheme(scheme).WithObjects(batchOrderGateObjects(view, kase)...).Build()
	target := revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision)
	surges, down := int32(0), taken
	if side.strategy == workloadtypes.UpdateStrategySurgeThenDrain || side.strategy == "" {
		surges, down = taken, 0
	}
	admitted, gate, reason = coordination.EvaluateUpdateGate(context.Background(), reads, view.Service, c,
		ir.Status.CurrentRevision, target, nil, kase.rules, side.strategy, surges, down)
	return admitted, gate, reason, true
}

// batchOrderRowStarted reports a status row that shows a start toward a
// revision: the Instance runs it, or the row or its open update aims at it.
func batchOrderRowStarted(row v1beta1.OMENativeInstanceStatus, revision string) bool {
	op := row.Operation
	toward := row.TargetRevision == revision || (op != nil && op.Type == v1beta1.InstanceOperationUpdate && op.TargetRevision == revision)
	return revision != "" && (row.RunningRevision == revision || toward)
}

// batchOrderWithStartsWritten is the replica of the tick before with the
// rows of some Instances as this tick shows them. The engine's pass writes
// each start on its row before it asks the gate about the next one. So this
// is what the gate reads for that next start. False when this tick's rows
// do not show a start on every Instance named.
func batchOrderWithStartsWritten(before, now *v1beta1.InferenceReplica, started []int32) (*v1beta1.InferenceReplica, bool) {
	rows := slices.Clone(before.Status.InstanceStatuses)
	shown := 0
	for _, row := range now.Status.InstanceStatuses {
		if !slices.Contains(started, row.Index) || !batchOrderRowStarted(row, now.Status.UpdateRevision) {
			continue
		}
		for i := range rows {
			if rows[i].Index == row.Index {
				rows[i] = *row.DeepCopy()
				shown++
			}
		}
	}
	written := before.DeepCopy()
	written.Status.InstanceStatuses = rows
	return written, shown == len(started)
}

// batchOrderCopyView keeps one tick's picture for the tick after it: the
// service, the replicas, the pods and the revisions, each copied.
func batchOrderCopyView(view replay.TickView) replay.TickView {
	out := view
	if view.Service != nil {
		out.Service = view.Service.DeepCopy()
	}
	out.Replicas = make(map[v1beta1.ComponentType]*v1beta1.InferenceReplica, len(view.Replicas))
	for c, ir := range view.Replicas {
		out.Replicas[c] = ir.DeepCopy()
	}
	out.Pods = make(map[v1beta1.ComponentType][]*corev1.Pod, len(view.Pods))
	for c, pods := range view.Pods {
		for _, pod := range pods {
			out.Pods[c] = append(out.Pods[c], pod.DeepCopy())
		}
	}
	out.Revisions = make([]*appsv1.ControllerRevision, 0, len(view.Revisions))
	for _, revision := range view.Revisions {
		out.Revisions = append(out.Revisions, revision.DeepCopy())
	}
	return out
}
