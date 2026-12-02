package coordination

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Canary members keep a compatible partner during a protocol change.

// canaryPairingISVC declares the engine and the decoder in one canary group
// with the given target protocol, the other shape admission lets a
// pairing-protocol change roll in; the active run records that group, since
// the gates read the recorded plan.
func canaryPairingISVC(protocol string) *v1beta1.InferenceService {
	isvc := pairingISVC(protocol)
	isvc.Spec.Rollout.Groups[0].BlueGreen = nil
	isvc.Spec.Rollout.Groups[0].Canary = &v1beta1.GroupCanary{}
	return pinActiveRun(isvc)
}

// A start can restore a missing partner when neither side can otherwise proceed.

// The pictures below are a prefill/decode service of 2 engines and 6
// decoders, both replaced one at a time by RecreatePod (maxUnavailable 1)
// in one blueGreen group, whose pairing protocol is changed from pair-v1
// to pair-v2 and, while that change is half done, to pair-v3. The engine's
// floor is 1 and never holds a step; the decoder's floor is 5 of 6, and an
// old engine is the only partner its old decoders have.

// threeCohortCRs are the revisions of both Components for pair-v1, pair-v2
// and the roll target; the target revision hash is the one forwardTarget
// builds for the gate, so rows on it read as promoted to the batch step.
func threeCohortCRs(targetProtocol string) []client.Object {
	var out []client.Object
	for _, comp := range pairingComponents {
		out = append(out,
			pairingCR("prod", "llama", comp, "v1", "pair-v1"),
			pairingCR("prod", "llama", comp, "v2", "pair-v2"),
			pairingCR("prod", "llama", comp, "target", targetProtocol),
		)
	}
	return out
}

// rolledPairingIR is sizedPairingIR with the counters the budget gate and
// the batch step read: the roll's update revision is the target, and every
// listed row serves.
func rolledPairingIR(component v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, replicas, maxUnavailable int, hashes ...string) *v1beta1.InferenceReplica {
	ir := sizedPairingIR("prod", "llama", component, servingInstances("llama", component, hashes...), strategy, replicas, maxUnavailable)
	ir.Status.UpdateRevision = "llama-" + string(component) + "-target"
	ir.Status.Replicas = int32(replicas)
	ir.Status.ServingReplicas = int32(len(hashes))
	ir.Status.ReadyReplicas = int32(len(hashes))
	return ir
}

// An old decoder stays until a compatible prefill pod serves.

// decoderFirstStart asks the whole gate stack, under the given operator
// defaults, about the next start of component from the pair-v1 revision.
func decoderFirstStart(t *testing.T, isvc *v1beta1.InferenceService, defaults GroupDefaults, component v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType, objs ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluateUpdateGate(context.Background(), c, isvc, component, "llama-"+string(component)+"-v1", forwardTarget(isvc, component), nil, defaults, strategy, 0, 0)
}

// The order in which replacements serve determines which old pods can drain.

// fleetPods builds n routable pods of one Component and cohort, one per
// Instance index starting at firstIdx, on surge ordinal `ordinal`.
func fleetPods(comp v1beta1.ComponentType, firstIdx, n int, ordinal int, proto string, ready bool) []client.Object {
	out := make([]client.Object, 0, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("llama-%s-%d-default-%d", comp, firstIdx+i, ordinal)
		out = append(out, drainPod("llama", comp, name, "default", proto, ready))
	}
	return out
}

// replicaWith is a Component's InferenceReplica declaring an update
// strategy ("" leaves the lifecycle block unset, the SurgeThenDrain default).
func replicaWith(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType) *v1beta1.InferenceReplica {
	ir := pairingIR(isvc.Namespace, isvc.Name, comp, nil)
	if strategy != "" {
		ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: strategy}}
	}
	return ir
}

func requireHeld(t *testing.T, allowed bool, gate v1beta1.RolloutHoldGate, reason, why string) {
	t.Helper()
	if allowed {
		t.Fatalf("%s: drain allowed (gate=%q reason=%q)", why, gate, reason)
	}
	if gate != v1beta1.RolloutHoldGatePairing {
		t.Errorf("gate = %q, want Pairing", gate)
	}
	if !strings.Contains(reason, "cannot pair") {
		t.Errorf("reason must say the replacement cannot pair yet: %s", reason)
	}
}

// withRows gives a replica the Instance rows the drain gate reads attempts
// from.
func withRows(ir *v1beta1.InferenceReplica, rows ...v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	ir.Status.InstanceStatuses = rows
	return ir
}

// sizedReplica is a Component's InferenceReplica with its desired count and
// update strategy, and the maxUnavailable budget its rollingUpdate declares:
// the numbers the pairable floor is read from.
func sizedReplica(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, replicas, maxUnavailable int) *v1beta1.InferenceReplica {
	ir := replicaWith(isvc, comp, strategy)
	ir.Spec.Replicas = ptr.To(int32(replicas))
	ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt(maxUnavailable))}
	return ir
}

// Drain decisions account for serving conditions as the kubelet reports them.

// rotationPod is a pod as the apiserver holds it once the kubelet has
// reported on it: the labels of drainPod, the serving gate among its
// readiness gates and, when it serves, ContainersReady, the serving gate and
// Ready all True. A pod that does not serve yet carries no serving gate and
// is not Ready.
func rotationPod(comp v1beta1.ComponentType, idx int, runner string, member int, proto string, serves bool) *corev1.Pod {
	name := fmt.Sprintf("llama-%s-%d-%s-%d", comp, idx, runner, member)
	pod := drainPod("llama", comp, name, runner, proto, serves)
	pod.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: podreadiness.ConditionType}}
	pod.Status.Phase = corev1.PodRunning
	if serves {
		pod.Status.Conditions = append(pod.Status.Conditions,
			corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
			corev1.PodCondition{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue})
	}
	return pod
}

// These fixtures describe serving partners when a pod is ready to drain.

// drainPod builds a routable OMENative pod of one cohort: the labels Render
// stamps, a revision hash (which is what makes it routable), and PodReady
// when `ready`. runner "worker" makes it a gang worker, which never routes.
// The Instance index and pod ordinal labels are read off a name of the form
// `<prefix>-<component>-<index>-<runner>-<ordinal>`, the way Render names
// pods; a name of another shape carries neither label.
func drainPod(isvcName string, comp v1beta1.ComponentType, name, runner, proto string, ready bool) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod", Name: name,
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: isvcName,
			constants.OMEComponentLabel:           string(comp),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelRunner:                     runner,
			query.LabelRevisionHash:               "rev" + strings.ReplaceAll(proto, "-", ""),
		},
	}}
	if parts := strings.Split(name, "-"); len(parts) >= 5 {
		pod.Labels[query.LabelInstanceIdx] = parts[len(parts)-3]
		pod.Labels[query.LabelPodOrdinal] = parts[len(parts)-1]
	}
	if proto != "" {
		pod.Labels[query.LabelPairingProtocol] = proto
	}
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return pod
}

func drainGate(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, sources []string, objs ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluatePairingDrain(context.Background(), c, isvc, comp, forwardTarget(isvc, comp), GroupDefaults{}, sources)
}

// Protocol changes require compatible partners across group sizes and rollout strategies.

// This file drives the two pairing gates (CheckPairing at a start,
// EvaluatePairingDrain before an old pod leaves) and the gate stack that
// calls them over the reference prefill/decode shapes during a
// pairing-protocol change, in the world of
// pd_pacing_gates_never_wait_on_each_other_test.go. Beside that world's
// moves (a partition, a scale, a policy or rule edit, a gang member lost,
// a failure, a spent retry schedule, a canary step) it pushes a further
// revision as the one event at seven seed moments of a plain roll (idle,
// settling, rotating, draining, the last Instance, a canary step, held),
// in a breadth-first walk of 30 states from the first admission (80 in
// full mode) and in two random runs (three): a second protocol change
// while the first is open, a change back to the protocol the roll started
// from, or a protocol change on a roll that had none, which is where a
// kept replacement held to a revision the roll moved past, a peer whose promoted pod
// is not yet counted, and the pairable minimum of each side meet.
//
// Beside the world's readings (no two sides waiting on each other, no
// budget exceeded, the batch promise, the classifier) it reads the
// pairable capacity after every step the gates admitted: no side falls
// below its pairable minimum unless it already was, the fleet keeps a
// pairable pair, and a standstill names the gate the pairing gates wait
// on. A step the gates admit as the cheapest of a held picture or as an
// escape is reported in a
// class of its own.
//
// OME_PAIRING_HUNT=full widens the configurations and the bounds for
// a long local run; OME_PAIRING_HUNT_ONLY=<text> keeps the configurations whose
// name contains the text.

// huntPairable is the pairable capacity of one state: each pairing side's
// serving pods by cohort, the same as the gates count them (a promoted
// Instance whose pods the counters have not caught up with left out, as
// it is for the one status write the gates read it in), each side's
// Instances with the cohorts of their serving pods, each side's pairable
// minimum, and the Instances with a partner.
type huntPairable struct {
	serving        map[v1beta1.ComponentType]map[string]int32
	gatesServing   map[v1beta1.ComponentType]map[string]int32
	instances      map[v1beta1.ComponentType]map[string][]string
	gatesInstances map[v1beta1.ComponentType]map[string][]string
	minimums       map[v1beta1.ComponentType]pairFloor
	pairable       map[v1beta1.ComponentType]int32
	gatesPairable  map[v1beta1.ComponentType]int32
	pair           bool
}

// servingCohorts are the cohorts of one row's pods in rotation: its own
// pods' when they serve, its replacement's once that serves. A promoted
// Instance whose pods the counters have not caught up with serves its own
// cohort, the middle revision's after a further push.
func (w *huntWorld) servingCohorts(s huntSide, idx int) []string {
	source, attempted := w.rowProtocols(s, idx)
	var out []string
	switch s.rows[idx] {
	case huntOld, huntRetriesStopped, huntFailedSurge, huntFailedGangKept, huntOpenSurge, huntSurgeShort, huntSurgeLostNode, huntSurgeRefused,
		huntOldShort, huntOldLostMember, huntOldUnreported, huntOldLostNode:
		out = append(out, source)
	case huntReplacementHeld, huntReplacementShort:
		out = append(out, source, attempted)
	case huntPromoted, huntPromotedShort, huntPromotedUnreported, huntSourceDrainBlocked:
		out = append(out, attempted)
	case huntPromotedUncounted:
		if s.srcMiddle(idx) {
			out = append(out, source)
		} else {
			out = append(out, attempted)
		}
	}
	return out
}

// countedByGates reports a row whose serving pods the gates count: every
// row but a promoted Instance whose counters still read the publication
// before its pods served.
func countedByGates(r huntRow) bool { return r != huntPromotedUncounted }

// pairablePicture reads the pairable capacity of a state with the gates'
// own counting (pairableInstanceCount, pairableServingPairExists) and
// each side's pairable minimum as the gate context resolves it: under the
// group's pacing while a group stands, the recorded group's once an edit
// removed it, the side's own budget in a canary unit.
func (w *huntWorld) pairablePicture(st *huntState) huntPairable {
	p := huntPairable{
		serving:        map[v1beta1.ComponentType]map[string]int32{},
		gatesServing:   map[v1beta1.ComponentType]map[string]int32{},
		instances:      map[v1beta1.ComponentType]map[string][]string{},
		gatesInstances: map[v1beta1.ComponentType]map[string][]string{},
		minimums:       map[v1beta1.ComponentType]pairFloor{},
		pairable:       map[v1beta1.ComponentType]int32{},
		gatesPairable:  map[v1beta1.ComponentType]int32{},
	}
	eng, dec := w.pairIndex()
	if eng < 0 || dec < 0 {
		return p
	}
	svc := w.service(st)
	var groupPacing *v1beta1.CoordinationPacing
	if groups := svc.Spec.Rollout.Groups; len(groups) > 0 {
		if ru := groups[0].RollingUpdate; ru != nil {
			groupPacing = &v1beta1.CoordinationPacing{MaxUnavailable: ru.MaxUnavailable, MaxSurge: ru.MaxSurge}
		}
	} else if ru := w.isvc.Spec.Rollout.Groups[0].RollingUpdate; ru != nil {
		groupPacing = &v1beta1.CoordinationPacing{MaxUnavailable: ru.MaxUnavailable, MaxSurge: ru.MaxSurge}
	}
	for _, i := range []int{eng, dec} {
		comp, s := w.cfg.members[i].comp, st.sides[i]
		p.serving[comp], p.gatesServing[comp] = map[string]int32{}, map[string]int32{}
		p.instances[comp], p.gatesInstances[comp] = map[string][]string{}, map[string][]string{}
		for idx, r := range s.rows {
			for _, cohort := range w.servingCohorts(s, idx) {
				p.serving[comp][cohort]++
				key := fmt.Sprint(idx)
				p.instances[comp][key] = append(p.instances[comp][key], cohort)
				if countedByGates(r) {
					p.gatesServing[comp][cohort]++
					p.gatesInstances[comp][key] = append(p.gatesInstances[comp][key], cohort)
				}
			}
		}
		ir := w.replica(i, s)
		if w.cfg.canary != nil {
			p.minimums[comp] = ownPairableMinimum(ir)
		} else {
			p.minimums[comp] = resolvePairFloor(ir, pacingWithDefaults(groupPacing, w.cfg.defaults))
		}
	}
	for _, comp := range pairingComponents {
		p.pairable[comp] = pairableInstanceCount(p.instances[comp], p.serving[pairingPeer(comp)])
		p.gatesPairable[comp] = pairableInstanceCount(p.gatesInstances[comp], p.gatesServing[pairingPeer(comp)])
	}
	p.pair = pairableServingPairExists(p.serving)
	return p
}

// servingSides counts the pairing sides with a serving Instance.
func (p huntPairable) servingSides() int {
	n := 0
	for _, comp := range pairingComponents {
		if totalServing(p.serving[comp]) > 0 {
			n++
		}
	}
	return n
}

// breach names the first side a step took below its pairable minimum
// while it stood at or above the smaller of the minimum and its count
// before the step, the gates' own rule for a hold on the minimum; "" when
// none.
func (p huntPairable) breach(before huntPairable) string {
	return breachOf(p.pairable, before.pairable, p.minimums)
}

func breachOf(after, before map[v1beta1.ComponentType]int32, minimums map[v1beta1.ComponentType]pairFloor) string {
	for _, comp := range pairingComponents {
		minimum := minimums[comp]
		if !minimum.Applies() {
			continue
		}
		if after[comp] < minimum.floor && after[comp] < before[comp] {
			return fmt.Sprintf("the %s keeps %d pairable Instance(s), below its %s, from %d before the step", comp, after[comp], minimum, before[comp])
		}
	}
	return ""
}

// drainDecision reports a move whose capacity change is the drain gate's
// answer: an old pod or a removed replacement leaving rotation on a
// release, a removal, a surge that serves and is promoted, a mended
// replacement promoted, or the further push removing the replacements
// it does not keep.
func drainDecision(mv huntMove) bool {
	switch mv.kind {
	case "release", "remove", "serve", "mend", "repush":
		return true
	}
	return false
}

// readPairingBreach reads the pairable capacity across one move: parent is
// the state the move landed on, moved the state after the move and before
// the admission that follows, settled the state after it. A drop below the
// pairable minimum, or the last pairable pair lost, is the drain gate's
// when the move is its decision and the start-time gate's when the
// admission's starts made it; nil when the capacity held.
func (w *huntWorld) readPairingBreach(parent, moved, settled *huntState, mv huntMove) *huntFinding {
	if !w.transition(settled) {
		return nil
	}
	target := w.targetProtocol(settled)
	before, afterMove, after := w.pairablePicture(parent), w.pairablePicture(moved), w.pairablePicture(settled)
	if drainDecision(mv) && before.transitionInFlight(target) {
		if f := w.drainBreach(parent, moved, settled, mv, before, afterMove); f != nil {
			return f
		}
	}
	why, pairLost := after.breach(afterMove), afterMove.pair && !after.pair && after.servingSides() == 2
	if why == "" && !pairLost {
		return nil
	}
	if !afterMove.transitionInFlight(target) {
		// The gates are inert while no serving Instance they count runs a
		// protocol other than the target's; a promoted Instance whose pods
		// are not yet counted is not a serving Instance to them.
		return &huntFinding{class: "step-below-the-pairable-minimum-outside-a-transition", state: settled,
			message: fmt.Sprintf("the starts admitted after %s left %s while the gates read no transition in flight (serving %v, the gates count %v)", mv, why, afterMove.serving, afterMove.gatesServing)}
	}
	if comp, ok := breachSide(after, afterMove); ok {
		if f := w.lossOfTheStartsThemselves(moved, settled, mv, comp, why, afterMove, after); f != nil {
			return f
		}
	}
	class, reason := w.classifyAdmittedStart(moved, settled)
	switch {
	case class != "":
		return &huntFinding{class: class, state: settled, message: fmt.Sprintf("the gate admitted the start as %q; %s", reason, why)}
	case why != "":
		return &huntFinding{class: "step-below-the-pairable-minimum", state: settled,
			message: fmt.Sprintf("the starts admitted after %s left %s (the pairing gate's reading of the first: %q)", mv, why, reason)}
	}
	return &huntFinding{class: "step-left-no-pairable-pair", state: settled,
		message: fmt.Sprintf("the starts admitted after %s left no serving engine paired with a serving decoder: %v", mv, after.serving)}
}

// lossOfTheStartsThemselves reads a side's drop below its minimum against
// the starts admitted on it: a drop no larger than the in-place patches
// opened on that side is the patches' own pods leaving rotation, which
// the gate credits back and the budget bounds; a drop the Instances the
// gates count do not show beyond those patches falls on promoted
// Instances whose counters lag one status write. Nil when the drop is
// more than either.
func (w *huntWorld) lossOfTheStartsThemselves(moved, settled *huntState, mv huntMove, comp v1beta1.ComponentType, why string, afterMove, after huntPairable) *huntFinding {
	var inPlace int32
	for _, s := range w.admittedDrainStarts(moved, settled) {
		if s.inPlace && w.cfg.members[s.side].comp == comp {
			inPlace++
		}
	}
	podsLoss := afterMove.pairable[comp] - after.pairable[comp]
	gatesLoss := afterMove.gatesPairable[comp] - after.gatesPairable[comp]
	switch {
	case podsLoss <= inPlace:
		return &huntFinding{class: "in-place-patch-below-the-pairable-minimum", state: settled,
			message: fmt.Sprintf("the starts admitted after %s left %s: %d in-place patch(es) of the %s took their own pods out of rotation", mv, why, inPlace, comp)}
	case gatesLoss <= inPlace:
		return &huntFinding{class: "step-below-the-pairable-minimum-behind-the-counters", state: settled,
			message: fmt.Sprintf("the starts admitted after %s left %s by the pods, while the Instances the gates count lost nothing beyond %d in-place patch(es) (%v counted of %v)", mv, why, inPlace, after.gatesPairable, after.pairable)}
	}
	return nil
}

// breachSide is the first side a step took below its pairable minimum by
// the pods' counting.
func breachSide(after, before huntPairable) (v1beta1.ComponentType, bool) {
	for _, comp := range pairingComponents {
		minimum := after.minimums[comp]
		if minimum.Applies() && after.pairable[comp] < minimum.floor && after.pairable[comp] < before.pairable[comp] {
			return comp, true
		}
	}
	return "", false
}

// drainBreach reads the drain gate's decision across one move: a side
// taken below its pairable minimum (a kept replacement removed by the push
// is its own class) or the last pairable pair lost; nil when the capacity
// held.
func (w *huntWorld) drainBreach(parent, moved, settled *huntState, mv huntMove, before, afterMove huntPairable) *huntFinding {
	if why := afterMove.breach(before); why != "" {
		class := "drain-below-the-pairable-minimum"
		if w.replacementRemoved(parent, moved) {
			class = "replacement-removed-below-the-pairable-minimum"
		}
		return &huntFinding{class: class, state: settled, message: fmt.Sprintf("after %s the drain gate's answer left %s", mv, why)}
	}
	if before.pair && !afterMove.pair && afterMove.servingSides() == 2 {
		return &huntFinding{class: "drain-left-no-pairable-pair", state: settled,
			message: fmt.Sprintf("after %s no serving engine pairs with a serving decoder: %v", mv, afterMove.serving)}
	}
	return nil
}

// targetProtocol is the pairing protocol of the revision the roll moves to
// at a state.
func (w *huntWorld) targetProtocol(st *huntState) string {
	protocols := w.cfg.protocols()
	if st.pushed {
		return protocols[2]
	}
	return protocols[1]
}

// transitionInFlight reports a picture in which the pairing gates are
// active: some serving pod the gates count runs a protocol other than the
// target's.
func (p huntPairable) transitionInFlight(target string) bool {
	for _, comp := range pairingComponents {
		for proto, n := range p.gatesServing[comp] {
			if n > 0 && proto != "" && proto != target {
				return true
			}
		}
	}
	return false
}

// admittedStart is one drain-first start the admission after a move
// opened: its side and row, whether it patches the pod in place, and
// whether the roll opened it with no gate asked.
type admittedStart struct {
	side, idx int
	inPlace   bool
	exempt    bool
}

// admittedDrainStarts lists the drain-first starts the admission opened
// between moved and settled, in side and index order.
func (w *huntWorld) admittedDrainStarts(moved, settled *huntState) []admittedStart {
	var out []admittedStart
	for i := range w.cfg.members {
		for idx, r := range settled.sides[i].rows {
			if !r.openDrain() || idx >= len(moved.sides[i].rows) || moved.sides[i].rows[idx].openDrain() {
				continue
			}
			out = append(out, admittedStart{side: i, idx: idx, inPlace: r == huntOpenInPlace, exempt: idx < 64 && settled.sides[i].exempt&(1<<idx) != 0})
		}
	}
	return out
}

// classifyAdmittedStart names what admitted the drain-first starts that
// took a side below its pairable minimum. A start the roll opened with no
// gate asked (a gang short of a worker it rebuilds) and a patch in place,
// whose returning pod the gate credits, are read in classes of their own.
// For the rest the pairing gate is asked again, on the picture the
// admission began with, about the first of them, and the escape it took
// is named when it took one: the rule that admits the cheapest step
// when the minimum holds every step, or the one-by-one wall and the final
// hop that keep a transition live. The gate's reason is returned beside
// the class, empty when the start was admitted on the ordinary rules.
func (w *huntWorld) classifyAdmittedStart(moved, settled *huntState) (class, reason string) {
	starts := w.admittedDrainStarts(moved, settled)
	target := w.targetProtocol(moved)
	inPlaceOnly := len(starts) > 0
	for k := range starts {
		s := &starts[k]
		if s.exempt {
			return "rebuild-with-no-gate-asked-below-the-pairable-minimum", "a gang short of a worker rebuilt by the roll with no gate asked"
		}
		if !s.inPlace {
			inPlaceOnly = false
		}
		if source, _ := w.rowProtocols(moved.sides[s.side], s.idx); source == target && !s.inPlace {
			return "same-cohort-step-below-the-pairable-minimum", fmt.Sprintf("%s Instance %d already runs the target protocol %q, so the start-time gate charged its step to no cohort", w.cfg.members[s.side].comp, s.idx, target)
		}
	}
	// Each start is asked again, with its own mechanics, on the picture
	// before the admission; the first whose answer names a rule of the
	// gate names the class.
	for _, s := range starts {
		m := w.cfg.members[s.side]
		if m.comp != v1beta1.EngineComponent && m.comp != v1beta1.DecoderComponent {
			continue
		}
		gate := ResolveGateContextWithDefaults(w.ctx, w.client(moved), w.service(moved), m.comp, w.cfg.defaults)
		gate.TargetRevision = w.rollTargetFor(moved, s.side)
		strategy := workloadtypes.UpdateStrategyRecreatePod
		if s.inPlace {
			strategy = workloadtypes.UpdateStrategyInPlaceIfPossible
		}
		w.gateCalls++
		answer := gate.pairingVerdict(w.fromRevisionFor(moved.sides[s.side], s.side, s.idx), strategy, 0, 0).reason
		if reason == "" {
			reason = answer
		}
		switch {
		case strings.Contains(answer, "holds every step of the engine and the decoder"):
			return "cheapest-step-below-the-pairable-minimum", answer
		case strings.Contains(answer, "last serving instance"), strings.Contains(answer, "final hop"), strings.Contains(answer, "no serving engine+decoder pair exists"):
			return "escape-step-below-the-pairable-minimum", answer
		case strings.Contains(answer, "no pairing protocol transition in flight"):
			return "step-below-the-pairable-minimum-outside-a-transition", answer
		}
	}
	if inPlaceOnly {
		return "in-place-patch-below-the-pairable-minimum", "an in-place patch whose returning pod the gate credits"
	}
	return "", reason
}

// replacementRemoved reports a move that removed a kept replacement: a row
// kept with its replacement in rotation before the move stands as a plain
// old Instance after it, its attempt gone (the further push's answer to a
// replacement the drain gate does not keep, or the removal move).
func (w *huntWorld) replacementRemoved(parent, moved *huntState) bool {
	for i := range parent.sides {
		for idx, r := range parent.sides[i].rows {
			if r == huntReplacementHeld && idx < len(moved.sides[i].rows) && moved.sides[i].rows[idx] == huntOld {
				return true
			}
		}
	}
	return false
}

// pairingStandstill reads a standstill the shared classifier could not
// name by the pairing gates' part in it: a side the pairing gates hold
// still (its start under the Pairing gate, or its old pods kept by the
// drain gate) beside the other side's hold names the two gates that wait
// on each other; a kept replacement on each side names the two holds the
// kept replacements wait across. A stop the operator's partition does not
// explain is read on the picture with every partition cleared, where the
// shared classifier read it.
func (w *huntWorld) pairingStandstill(st *huntState, class, message string) (string, string) {
	if class != "no-way-out" && class != "sides-wait-on-each-other" {
		return class, message
	}
	eng, dec := w.pairIndex()
	if eng < 0 || dec < 0 {
		return class, message
	}
	probe := st
	if st.partitioned() && w.cfg.canary == nil {
		probe = w.withoutPartitions(st)
	}
	kept := func(i int) bool { return probe.sides[i].count(huntReplacementHeld) > 0 }
	pairingHeld := func(i int) bool {
		h := probe.holds[i]
		return (h != nil && h.gate == v1beta1.RolloutHoldGatePairing) || kept(i)
	}
	switch e, d := pairingHeld(eng), pairingHeld(dec); {
	case kept(eng) && kept(dec):
		return "kept-replacements-wait-on-each-other-across-" + holdName(probe.holds[eng]) + "-and-" + holdName(probe.holds[dec]), message
	case e && d:
		return "pairing-gates-wait-on-each-other-across-" + holdName(probe.holds[eng]) + "-and-" + holdName(probe.holds[dec]), message
	case e:
		return "pairing-gate-waits-on-" + holdName(probe.holds[dec]), message
	case d:
		return "pairing-gate-waits-on-" + holdName(probe.holds[eng]), message
	}
	return class, message
}

// holdName names the gate behind a hold in a class name.
func holdName(h *huntHold) string {
	if h == nil {
		return "no-hold"
	}
	switch h.gate {
	case v1beta1.RolloutHoldGateRatio:
		if strings.Contains(h.reason, "outpace") || strings.Contains(h.reason, "skew") {
			return "the-ratio-rule"
		}
		return "the-batch-step"
	case v1beta1.RolloutHoldGateBudget:
		return "the-budget"
	case v1beta1.RolloutHoldGateHeld:
		return "the-held-record"
	case v1beta1.RolloutHoldGateRetryBlock:
		return "the-retry-schedule"
	case v1beta1.RolloutHoldGateSequential:
		return "the-sequential-gate"
	case v1beta1.RolloutHoldGatePlan:
		return "the-plan-gate"
	case v1beta1.RolloutHoldGatePairing:
		return "the-pairing-gate"
	}
	return strings.ToLower(string(h.gate))
}

// Batch progress accounts for a peer that must keep its old pod serving.

// The pictures below are a pairing-protocol change, pair-v1 to pair-v2, on
// a prefill/decode service in one blueGreen group where the side with fewer
// Instances surges. Its last replacement serves beside its old pod, and the
// drain-time pairing gate keeps that old pod in rotation: it is the last
// partner of the other side's Instances still on pair-v1. The Instance
// stays at step Surge with two serving pods until those Instances have
// moved, which takes the other side's next batch of starts.

// surgeReplacementServingRow is one Instance of a surging member whose replacement
// serves beside its old pod, the attempt still at step Surge: the drain
// gate has not let the old pod leave.
func surgeReplacementServingRow(comp v1beta1.ComponentType, index int32) v1beta1.OMENativeInstanceStatus {
	target := "llama-" + string(comp) + "-target"
	return v1beta1.OMENativeInstanceStatus{
		Index:           index,
		Phase:           v1beta1.OMENativeInstanceUpdating,
		RunningRevision: "llama-" + string(comp) + "-v1",
		TargetRevision:  target,
		PodCount:        2,
		ReadyPodCount:   2,
		ServingPodCount: 2,
		Operation:       &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: target},
	}
}

// cohortPods builds the routable serving pods of one side: a pair-v2 pod
// for each promoted Instance, a pair-v1 pod for each old one, and both for
// the Instance handing over (none when handOver is negative).
func cohortPods(comp v1beta1.ComponentType, promoted, old []int, handOver int) []client.Object {
	name := func(index, ordinal int) string {
		return fmt.Sprintf("llama-%s-%d-default-%d", comp, index, ordinal)
	}
	var out []client.Object
	for _, i := range promoted {
		out = append(out, drainPod("llama", comp, name(i, 1), "default", "pair-v2", true))
	}
	for _, i := range old {
		out = append(out, drainPod("llama", comp, name(i, 0), "default", "pair-v1", true))
	}
	if handOver >= 0 {
		out = append(out,
			drainPod("llama", comp, name(handOver, 0), "default", "pair-v1", true),
			drainPod("llama", comp, name(handOver, 1), "default", "pair-v2", true))
	}
	return out
}

// indexes lists the Instances from through to.
func indexes(from, to int) []int {
	var out []int
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

// revisionsOf names the revision each Instance runs: n on the target, then
// the rest on pair-v1.
func revisionsOf(promoted, total int) []string {
	out := make([]string, 0, total)
	for i := 0; i < total; i++ {
		if i < promoted {
			out = append(out, "target")
			continue
		}
		out = append(out, "v1")
	}
	return out
}

// askStart asks the whole gate stack about the next start of component on
// the given mechanism, from the pair-v1 revision.
func askStart(t *testing.T, isvc *v1beta1.InferenceService, objs []client.Object, component v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluateUpdateGate(context.Background(), c, isvc, component, "llama-"+string(component)+"-v1", forwardTarget(isvc, component), nil, GroupDefaults{}, strategy, 0, 0)
}

// These fixtures assign protocols and revisions to engines and decoders.

// pairingScheme registers both the OME types (InferenceReplica) and appsv1
// (ControllerRevision) the pairing gate reads.
func pairingScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	// The unavailability gate lists the Component's pods, so a client with
	// no pods must still answer the list with none.
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	return scheme
}

// pairingCR builds the ControllerRevision `<isvc>-<component>-<hash>` carrying
// the pairing annotation the way EnsureControllerRevisionFromHash stamps it
// (absent when the protocol is empty).
func pairingCR(namespace, isvcName string, component v1beta1.ComponentType, hash, protocol string) *appsv1.ControllerRevision {
	cr := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      isvcName + "-" + string(component) + "-" + hash,
		},
	}
	if protocol != "" {
		cr.Annotations = map[string]string{query.LabelPairingProtocol: protocol}
	}
	return cr
}

// servingInstances builds one serving instance per named revision hash. The
// RunningRevision is recorded in the full `<isvc>-<component>-<hash>` form the
// controller writes.
func servingInstances(isvcName string, component v1beta1.ComponentType, hashes ...string) []v1beta1.OMENativeInstanceStatus {
	out := make([]v1beta1.OMENativeInstanceStatus, 0, len(hashes))
	for i, h := range hashes {
		inst := v1beta1.OMENativeInstanceStatus{Index: int32(i), ServingPodCount: 1}
		if h != "" {
			inst.RunningRevision = isvcName + "-" + string(component) + "-" + h
			inst.PodCount = 1
		}
		out = append(out, inst)
	}
	return out
}

func pairingIR(namespace, isvcName string, component v1beta1.ComponentType, instances []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      isvcName + "-" + string(component),
		},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: instances},
	}
}

// pairingISVC declares engine+decoder in one blueGreen group with the given
// target protocol ("" leaves the field unset).
func pairingISVC(protocol string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "prod"},
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
					BlueGreen:  &v1beta1.GroupBlueGreen{},
				}},
			},
		},
	}
	if protocol != "" {
		isvc.Spec.Rollout.PairingProtocol = ptr.To(protocol)
	}
	return pinActiveRun(isvc)
}

// forwardTarget is the roll target of an ordinary forward roll: a revision of
// the Component carrying the protocol the spec declares ("" leaves the
// revision unannotated).
func forwardTarget(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) *appsv1.ControllerRevision {
	return pairingCR(isvc.Namespace, isvc.Name, component, "target", isvc.Spec.RolloutPairingProtocol())
}

// pairingGate builds the gate for a forward-roll step of component.
func pairingGate(t *testing.T, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, objs ...client.Object) GateContext {
	t.Helper()
	return pairingGateTo(t, isvc, component, forwardTarget(isvc, component), objs...)
}

// pairingGateTo builds the gate for a step of component whose roll target is
// the given revision.
func pairingGateTo(t *testing.T, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, target *appsv1.ControllerRevision, objs ...client.Object) GateContext {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
	gate := ResolveGateContext(context.Background(), c, isvc, component)
	gate.TargetRevision = target
	return gate
}

// sizedPairingIR is pairingIR with the desired count, update strategy and
// maxUnavailable budget the pairable floor is read from.
func sizedPairingIR(namespace, isvcName string, component v1beta1.ComponentType, instances []v1beta1.OMENativeInstanceStatus, strategy v1beta1.UpdateStrategyType, replicas, maxUnavailable int) *v1beta1.InferenceReplica {
	ir := pairingIR(namespace, isvcName, component, instances)
	ir.Spec.Replicas = ptr.To(int32(replicas))
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          strategy,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt(maxUnavailable))},
	}}
	return ir
}

// settledRow is a serving Instance row with no attempt, running hash.
func settledRow(isvcName string, component v1beta1.ComponentType, index int, hash string) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Index:           int32(index),
		Phase:           v1beta1.OMENativeInstanceReady,
		RunningRevision: isvcName + "-" + string(component) + "-" + hash,
		PodCount:        1,
		ServingPodCount: 1,
	}
}

// surgingRow is the row of a single-pod Instance mid-surge: it runs
// runningHash, its surge is pinned to targetHash at the given step, and
// serving counts its pods in rotation (two once the replacement serves
// beside the source).
func surgingRow(isvcName string, component v1beta1.ComponentType, index int, runningHash, targetHash, step string, serving int32) v1beta1.OMENativeInstanceStatus {
	target := isvcName + "-" + string(component) + "-" + targetHash
	return v1beta1.OMENativeInstanceStatus{
		Index:           int32(index),
		Phase:           v1beta1.OMENativeInstanceUpdating,
		RunningRevision: isvcName + "-" + string(component) + "-" + runningHash,
		TargetRevision:  target,
		ServingPodCount: serving,
		Operation:       &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: step, TargetRevision: target},
	}
}

// Each side's rollout progress depends on the ratio between the two sides.

// This file drives the ratio rule of a prefill/decode group (maintainRatio
// and its tolerance: the lockstep over the two sides' new-version progress
// and the serving band, ratio.go) through the full gate stack while
// the operator resizes the group, in the world of
// pd_pacing_gates_never_wait_on_each_other_test.go. The configurations
// are the reference shapes (12:8, 15:15, 16:8, 20:10, 24:8, 30:10 and
// 12:4) at 10 percent under every update strategy pair: the pairs the
// ratio rule reaches on main, where one or both sides patch single pods in
// place and the batch step is off; the pairs the batch step governs, where
// the rule's reference is still written and its tolerance read; and a
// router beside the pair, which the band paces alone. Each side is scaled
// up or down by one Instance or by half, both sides together, and both to
// a new ratio, at every moment of the roll (idle, settling, rotating,
// draining, the last Instance, a side held on its spent retries), with and
// without a pairing-protocol change, under the group's own tolerance (5
// and a wide 20), the operator's default, no
// tolerance at all and the chart's keepRatio setting beside the rule, and
// with the reference a resize left behind while the group was idle.
//
// The reference the gates read is written by the production service pass
// (buildRatioState through BuildGroupStatus and MergeGroupStatus) as a move
// of its own, so every gate question between a resize and that pass reads
// the reference one pass behind the counts, as the controller does.
//
// Beside the world's readings (no hold without a way out, no two gates
// waiting on each other, the budgets, the batch step's shares where it
// governs) the model reads at every state (ratioReadings): the two sides'
// new-version shares, where the leading side may stand past the line the
// other side's share draws by at most max(1, ceil(tolerance x its count /
// 100)) of its own Instances, the allowance the ratio rule grants; the live
// serving ratio against the ratio the specs ask for, within the tolerance,
// a picture outside it read by its cause; and the reference against the
// counts once the service pass ran. A reading with no known cause fails.
//
// OME_RATIO_GATE_HUNT=full widens the configurations and the bounds;
// OME_RATIO_GATE_HUNT_ONLY=<text> keeps the configurations whose name
// contains the text.

// ratioTolerance is the tolerance the ratio rule resolves for the group:
// its maintainRatio tolerance, else the operator's default when the group
// sets maintainRatio without one; nil when no tolerance resolves, which
// disables the rule's bound.
func (w *huntWorld) ratioTolerance() *int32 {
	switch {
	case w.cfg.tolerance != nil:
		return w.cfg.tolerance
	case w.cfg.ratioRule:
		return w.cfg.defaults.RatioTolerancePercent
	}
	return nil
}

// shareCounts are one side's Instances as the ratio readings count them:
// the count the spec asks for, the Instances a partition holds, the ones
// promoted on the new version, the attempts open toward it, and whether an
// attempt failed, stopped retrying or the retries are spent.
type shareCounts struct {
	comp                  v1beta1.ComponentType
	count, held           int32
	promoted, open        int32
	creating, inPlaceOpen int32
	drainsOpen, uncounted int32
	failed                bool
	// retrying reports a retry record standing on the side: a rebuild of a
	// failed Instance may be in flight, written like a drain and asked of no
	// gate.
	retrying bool
}

func (s shareCounts) started() int32 { return s.promoted + s.open }

func (s shareCounts) movable() int32 { return s.count - s.held }

// sideShares counts side i's rows for the readings.
func (w *huntWorld) sideShares(st *huntState, i int) shareCounts {
	s := st.sides[i]
	held := s.held()
	out := shareCounts{comp: w.cfg.members[i].comp, count: int32(len(s.rows)), held: int32(len(held)), failed: s.schedule == scheduleHeld, retrying: s.schedule != scheduleNone}
	for idx, r := range s.rows {
		if held[idx] {
			continue
		}
		switch {
		case r == huntPromoted || r == huntPromotedUncounted || r == huntPromotedShort:
			out.promoted++
			if r == huntPromotedUncounted {
				out.uncounted++
			}
		case r.open():
			out.open++
			switch r {
			case huntOpenInPlace:
				out.inPlaceOpen++
			case huntOpenDrain:
				out.drainsOpen++
			}
		case r == huntCreating:
			out.creating++
		case r.ended():
			out.failed = true
		}
	}
	return out
}

// leadPast is how far side a's share stands past the line side b's share
// draws, in a's Instances, as a fraction num/den (den is b's movable
// count): started_a - started_b x movable_a / movable_b.
func leadPast(startedA, startedB int32, a, b shareCounts) (num, den int64) {
	return int64(startedA)*int64(b.movable()) - int64(startedB)*int64(a.movable()), int64(b.movable())
}

// ratioReadings reads the ratio rule's promises at one state of a group
// with a ratio rule; batch is the batch step's reading of the state, which
// says whether the step governs the pair in place of the rule.
func (w *huntWorld) ratioReadings(st *huntState, batch batchStep) []huntFinding {
	var out []huntFinding
	add := func(class, format string, args ...any) {
		out = append(out, huntFinding{class: class, message: fmt.Sprintf(format, args...), state: st})
	}
	if st.referenceOff {
		add("reference", "the service pass wrote the reference %s while the specs ask for %s", referenceRatioText(st.reference), referenceRatioText(st.desiredCounts(w.cfg.members)))
	}
	tolerance := w.ratioTolerance()
	eng, dec := w.pairIndex()
	if tolerance == nil || eng < 0 || dec < 0 || st.sides[eng].behind || st.sides[dec].behind {
		return out
	}
	e, d := w.sideShares(st, eng), w.sideShares(st, dec)
	if e.movable() <= 0 || d.movable() <= 0 {
		return out
	}
	for _, pair := range [][2]shareCounts{{e, d}, {d, e}} {
		lead, other := pair[0], pair[1]
		// The allowance the ratio rule grants, as batch_step_version_pictures_test.go reads it.
		allowance := int32(sideAllowance(*tolerance, lead.movable()))
		num, den := leadPast(lead.started(), other.started(), lead, other)
		if num <= int64(allowance)*den {
			continue
		}
		// One step of the leading side, in its Instances: its own budget on
		// the count it has now.
		step := int32(1)
		for _, m := range w.cfg.members {
			if m.comp == lead.comp && m.budget != "" {
				step = utils.ScaledCountFromIntOrString(ptr.To(intstr.Parse(m.budget)), lead.count, true)
			}
		}
		class := w.leadClass(st, batch, lead, other, num <= int64(allowance+step)*den)
		add(class, "the %s has started %d of %d (%d promoted, %d open) and the %s %d of %d: the %s stands %d.%d of its Instances past the line, more than its allowance of %d at tolerance %d",
			lead.comp, lead.started(), lead.movable(), lead.promoted, lead.open, other.comp, other.started(), other.movable(), lead.comp, num/den, (num%den)*10/den, allowance, *tolerance)
	}
	out = append(out, w.servingRatioReadings(st, batch, e, d, *tolerance)...)
	return out
}

// leadClass names the cause of a lead past the allowance, in this order:
// a batch step that pairs batch numbers under maintainRatio alone; a scale
// that widened or cut a side under the shares; a partition that moved the
// movable count; a lagging side whose attempts failed or whose retries are
// spent; a protocol change, where the pairing waiver lets a side run
// ahead; the named first side moving first inside a batch, by one step;
// else ratio-excess, which fails. withinAStep reports a lead at most one
// step of the leading side past the allowance.
func (w *huntWorld) leadClass(st *huntState, batch batchStep, lead, other shareCounts, withinAStep bool) string {
	keepRatio, firstSide := huntRulesOf(w.cfg.defaults)
	var added, removed, parts int32
	for _, s := range st.sides {
		added += s.added
		removed += s.removed
		parts += int32(w.cfg.parts) - int32(s.parts)
	}
	switch {
	case batch.governs && !keepRatio:
		return "version-mix-by-batch-number"
	case added > 0:
		return "version-mix-from-a-scale-up"
	case removed > 0:
		return "version-mix-from-a-scale-down"
	case parts > 0 || st.partitioned():
		return "version-mix-after-a-partition-change"
	case other.failed:
		return "version-mix-beside-a-held-side"
	case w.cfg.protocolChange:
		return "ratio-excess-in-protocol-change"
	case batch.governs && firstSide == lead.comp && withinAStep:
		return "version-mix-under-the-first-side"
	}
	return "ratio-excess"
}

// withinTolerance reports the two sides' serving counts within the
// tolerance of the ratio their specs ask for, read the way the operator
// wrote it and in exact arithmetic: with the side of the larger desired
// count on top (the engine on a tie), serving_top / serving_other sits
// inside (desired_top / desired_other) x (1 +- tolerance / 100). A side
// serving nothing is outside.
func withinTolerance(desired, serving map[v1beta1.ComponentType]int32, tolerance int32) bool {
	top, other := v1beta1.EngineComponent, v1beta1.DecoderComponent
	if desired[other] > desired[top] {
		top, other = other, top
	}
	if serving[top] <= 0 || serving[other] <= 0 {
		return false
	}
	ratio := int64(serving[top]) * int64(desired[other]) * 100
	base := int64(desired[top]) * int64(serving[other])
	return ratio >= base*int64(100-tolerance) && ratio <= base*int64(100+tolerance)
}

// servingRatioReadings reads the live serving ratio of the two sides
// against the ratio their specs ask for, within the tolerance
// (withinTolerance). A picture outside the tolerance is read by its cause, in
// this order: the batch step governing the pair, which never reads the
// serving ratio; a scale-up whose Instances have not come up; the reference
// one pass behind a resize; a promoted Instance whose pods the status has
// not counted yet; a failed Instance or spent retries; a failed Instance
// being rebuilt, which no gate is asked about; an in-place patch,
// whose pod is out of rotation while the band is waived for it; one drain
// of a side the band admitted as the one step no single step keeps inside
// the tolerance; two or more drains of a side admitted while its in-place
// peer's patches had the peer's serving count down; else
// serving-ratio-outside-tolerance, which fails.
func (w *huntWorld) servingRatioReadings(st *huntState, batch batchStep, e, d shareCounts, tolerance int32) []huntFinding {
	eng, dec := w.pairIndex()
	serving := map[v1beta1.ComponentType]int32{
		e.comp: w.replica(eng, st.sides[eng]).Status.ServingReplicas,
		d.comp: w.replica(dec, st.sides[dec]).Status.ServingReplicas,
	}
	desired := map[v1beta1.ComponentType]int32{e.comp: e.count, d.comp: d.count}
	if withinTolerance(desired, serving, tolerance) {
		return nil
	}
	oneStepBack := func(s shareCounts) bool {
		if s.drainsOpen != 1 {
			return false
		}
		back := map[v1beta1.ComponentType]int32{e.comp: serving[e.comp], d.comp: serving[d.comp]}
		back[s.comp]++
		return withinTolerance(desired, back, tolerance)
	}
	drainsBack := func(s shareCounts) bool {
		back := map[v1beta1.ComponentType]int32{e.comp: serving[e.comp], d.comp: serving[d.comp]}
		back[s.comp] += s.drainsOpen
		return withinTolerance(desired, back, tolerance)
	}
	peerPatchesInPlace := func(s shareCounts) bool {
		for _, m := range w.cfg.members {
			if m.comp == pairingPeer(s.comp) {
				return m.inPlace() && !m.isGang()
			}
		}
		return false
	}
	class := "serving-ratio-outside-tolerance"
	switch {
	case batch.governs:
		class = "serving-ratio-under-the-batch-step"
	case e.creating > 0 || d.creating > 0:
		class = "serving-ratio-while-a-scale-up-comes-up"
	case st.reference != nil && !maps.Equal(st.reference, st.desiredCounts(w.cfg.members)):
		class = "serving-ratio-before-the-service-pass"
	case e.uncounted > 0 || d.uncounted > 0:
		class = "serving-ratio-before-the-status-counts-a-promoted-pod"
	case e.failed || d.failed:
		class = "serving-ratio-beside-a-failed-instance"
	case (e.retrying && e.drainsOpen > 0) || (d.retrying && d.drainsOpen > 0):
		class = "serving-ratio-while-a-failed-instance-is-rebuilt"
	case e.inPlaceOpen > 0 || d.inPlaceOpen > 0:
		class = "serving-ratio-under-an-in-place-patch"
	case oneStepBack(e) || oneStepBack(d):
		class = "serving-ratio-one-step-outside-the-tolerance"
	case (e.drainsOpen > 1 && peerPatchesInPlace(e) && drainsBack(e)) || (d.drainsOpen > 1 && peerPatchesInPlace(d) && drainsBack(d)):
		class = "serving-ratio-drains-admitted-on-a-peer-patch-dip"
	}
	return []huntFinding{{class: class, state: st, message: fmt.Sprintf("%d %s and %d %s serve against %d:%d asked for: outside the tolerance of %d",
		serving[e.comp], e.comp, serving[d.comp], d.comp, e.count, d.count, tolerance)}}
}

// Editing a scaling policy during a rollout changes the counts used for pacing.

// This file drives the ratio rule of a prefill/decode group (the lockstep
// and the serving band of ratio.go, and the batch step where it governs
// the pair) through the full gate stack while a proportional scaling
// policy sizes one side from the other, in the world of
// pd_pacing_gates_never_wait_on_each_other_test.go with the readings of
// ratio_gate_model_test.go. The policy is the coordinator's: the operator
// scales the anchor alone, and the follower's count is written one service
// pass later from the anchor's replica (scaling.Target over the ratio, the
// follower's minimum of one), a resize the operator did not make. The
// configurations are the reference shapes at 10 percent under the pairs
// the rule reaches (one or both sides patched in place) and the pairs the
// batch step governs, with the decoder following the engine and the
// engine following the decoder, under the wide tolerance, the
// chart's default and the chart's keepRatio setting beside the rule.
// Beside them run configurations with the group's maxUnavailable and
// maxSurge at one Instance: a side of twelve or more Instances has an own
// budget of two or three at 10 percent, so its second drain is the group's
// unavailability gate's to deny and its second surge the group's surge
// gate's, and the budget reading is the production gates' rather than the
// world's own arithmetic alone.
//
// At every moment of the roll (idle, settling, rotating, draining, the
// last Instance, a side held on its spent retries) the operator edits the
// policy: adds one where none stands, at the ratio the counts already
// keep, at one that cuts the follower by half and at one that raises it by
// half; moves a standing policy's ratio down or up by half of the
// follower; moves the anchor onto the other side at the ratio that keeps
// its count; removes the policy, which leaves the follower at the count it
// carries. Beside the edits the anchor is scaled by one Instance or by
// half, each way, and one attempt fails.
//
// The readings are the world's (no hold without a way out, no two gates
// waiting on each other, no side past its own budget and no group past
// its budget, the batch step's shares where it governs) and the ratio
// rule's (ratioReadings: the two sides' shares against the allowance the
// ratio rule grants, the live serving ratio against the tolerance, the
// reference against the counts once the service pass ran). The
// coordinator's write of the follower is read as the scale it is; a
// reading with no known cause fails.
//
// Left out: no partition, no canary unit and so no canary-step moment, no
// pause, no rollback and no second push; gangs and a router beside the
// pair appear only in the full mode's sample.
//
// OME_RATIO_POLICY_HUNT=full widens the configurations and the bounds;
// OME_RATIO_POLICY_HUNT_ONLY=<text> keeps the configurations whose name
// contains the text.

// huntPolicy is the proportional scaling policy in force at a state: the
// pairing side whose count the coordinator writes (the follower) from the
// other side's (the anchor), and the ratio in thousandths. The zero value
// is no policy.
type huntPolicy struct {
	follower v1beta1.ComponentType
	milli    int64
}

func (p huntPolicy) String() string {
	if p.follower == "" {
		return "none"
	}
	return fmt.Sprintf("%s follows %s at %d.%03d", p.follower, pairingPeer(p.follower), p.milli/1000, p.milli%1000)
}

// initialPolicy is the policy the roll starts under: the configured
// follower at the ratio that gives it its configured count, none without
// a follower.
func (c huntConfig) initialPolicy() huntPolicy {
	if c.follower == "" {
		return huntPolicy{}
	}
	return huntPolicy{follower: c.follower, milli: c.followerMilli()}
}

// policySides is the index of the following side and of its anchor under
// the policy in force at a state, -1 for both when none stands.
func (w *huntWorld) policySides(st *huntState) (follower, anchor int) {
	follower, anchor = -1, -1
	if st.policy.follower == "" {
		return follower, anchor
	}
	for i, m := range w.cfg.members {
		switch m.comp {
		case st.policy.follower:
			follower = i
		case pairingPeer(st.policy.follower):
			anchor = i
		}
	}
	if follower < 0 || anchor < 0 {
		return -1, -1
	}
	return follower, anchor
}

// milliFor is the ratio in thousandths, the largest that gives the
// follower exactly target Instances from the anchor's count: scaling.Target
// rounds the product up, so target x 1000 / anchor rounded down lands on
// target for every anchor count under a thousand.
func milliFor(target, anchor int32) int64 {
	return int64(target) * 1000 / int64(anchor)
}

// followerTargets are the counts a policy edit may move the follower to
// from its count now: half of it taken away and half of it added, each
// at least one Instance and other than the count itself.
func followerTargets(n int32) []int32 {
	half := max(n/2, 1)
	var out []int32
	for _, t := range []int32{n - half, n + half} {
		if t >= 1 && t != n {
			out = append(out, t)
		}
	}
	return out
}

// policyMoves are the operator's edits of the scaling policy at a state,
// while the configuration has edits left: with no policy standing, one
// added with the decoder following the engine at the ratio the counts
// keep, at one that cuts the decoder by half and at one that raises it by
// half, and one with the engine following the decoder at the ratio the
// counts keep; with a policy standing, its ratio moved so the follower
// loses or gains half of itself, the anchor moved onto the other side at
// the ratio that keeps its count, and the policy removed.
func (w *huntWorld) policyMoves(st *huntState) []huntMove {
	if st.policyEdits <= 0 {
		return nil
	}
	eng, dec := w.pairIndex()
	if eng < 0 || dec < 0 {
		return nil
	}
	var out []huntMove
	add := func(p huntPolicy) { out = append(out, huntMove{kind: "policy", policy: p}) }
	count := func(i int) int32 { return int32(len(st.sides[i].rows)) }
	follower, anchor := w.policySides(st)
	if follower < 0 {
		add(huntPolicy{follower: v1beta1.DecoderComponent, milli: milliFor(count(dec), count(eng))})
		for _, t := range followerTargets(count(dec)) {
			add(huntPolicy{follower: v1beta1.DecoderComponent, milli: milliFor(t, count(eng))})
		}
		add(huntPolicy{follower: v1beta1.EngineComponent, milli: milliFor(count(eng), count(dec))})
		return out
	}
	for _, t := range followerTargets(count(follower)) {
		add(huntPolicy{follower: st.policy.follower, milli: milliFor(t, count(anchor))})
	}
	add(huntPolicy{follower: w.cfg.members[anchor].comp, milli: milliFor(count(anchor), count(follower))})
	add(huntPolicy{})
	return out
}

// A group limits how many extra instances may start.

// The group surge budget on an engine of gangs. A gang cannot swap one pod,
// so its surge builds the whole replacement gang as a row of its own at the
// first free index, beside its source: the source row carries the attempt at
// the Surge step and names the replacement's index, the replacement row
// carries the attempt at the GangSurgeTarget step until the old gang leaves
// and the replacement is promoted in its place. While a pair stands the
// replica publishes one row more than its spec asks for. The budget is a
// share of the count the spec asks for, so the extra row must not widen it:
// 4 gangs under the default quarter surge one at a time.

// gangRollFixture is one engine of gangs mid-roll under SurgeThenDrain, as
// its replica publishes it: desired gangs of one leader and one worker,
// promoted of them already replaced (the replacement row Ready on the new
// version at the index it was built at, the old row gone), open of them
// being replaced now (the pair described above, the replacement's pods not
// yet Ready), and failed rows whose pods died with no attempt open. Rows not
// listed are Ready on the old version. promotedUnready marks the promoted
// gangs' pods as restarting, so the member reads Waiting.
type gangRollFixture struct {
	desired         int32
	promoted        int32
	open            int32
	failed          int32
	promotedUnready bool
}

// gangPods is the pods of one gang here: one leader and one worker.
const gangPods int32 = 2

// gangRollRows builds the rows in index order. Replacement indices are
// taken from the desired count upward, as the engine takes the first free
// index, so the rows of a roll with promoted gangs start at promoted.
func gangRollRows(f gangRollFixture) []v1beta1.OMENativeInstanceStatus {
	target, old := batchRevision(v1beta1.EngineComponent, "target"), batchRevision(v1beta1.EngineComponent, "old")
	var rows []v1beta1.OMENativeInstanceStatus
	oldRow := func(index int32) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: old,
			PodCount: gangPods, ReadyPodCount: gangPods, ServingPodCount: gangPods, AvailablePodCount: gangPods}
	}
	next := f.promoted
	for i := int32(0); i < f.open; i++ {
		source := oldRow(next)
		source.Phase = v1beta1.OMENativeInstanceUpdating
		source.TargetRevision = target
		source.Operation = &v1beta1.InstanceOperation{ID: fmt.Sprintf("gangsurge-%d", next), Type: v1beta1.InstanceOperationUpdate,
			Step: workloadtypes.UpdateStepSurge, TargetRevision: target, SurgeIndex: ptr.To(f.desired + f.promoted + i)}
		rows = append(rows, source)
		next++
	}
	for i := int32(0); i < f.failed; i++ {
		rows = append(rows, v1beta1.OMENativeInstanceStatus{Index: next, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: old})
		next++
	}
	for ; next < f.desired; next++ {
		rows = append(rows, oldRow(next))
	}
	for i := int32(0); i < f.promoted; i++ {
		ready := gangPods
		if f.promotedUnready {
			ready = gangPods - 1
		}
		rows = append(rows, v1beta1.OMENativeInstanceStatus{Index: f.desired + i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target,
			PodCount: gangPods, ReadyPodCount: ready, ServingPodCount: ready, AvailablePodCount: ready})
	}
	for i := int32(0); i < f.open; i++ {
		k := f.desired + f.promoted + i
		rows = append(rows, v1beta1.OMENativeInstanceStatus{Index: k, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: target, PodCount: gangPods,
			Operation: &v1beta1.InstanceOperation{ID: fmt.Sprintf("gangsurgetarget-%d", k), Type: v1beta1.InstanceOperationUpdate,
				Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: target}})
	}
	return rows
}

// gangRollReplica is the engine's InferenceReplica for the fixture: the
// desired count, a gang of one leader and one worker, SurgeThenDrain with
// its own maxSurge of 2 (the group's quarter is the stricter cap), and the
// counters the replica controller derives from the rows.
func gangRollReplica(f gangRollFixture) *v1beta1.InferenceReplica {
	eng := v1beta1.EngineComponent
	target, old := batchRevision(eng, "target"), batchRevision(eng, "old")
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: batchNamespace, Name: batchServiceName + "-" + string(eng)},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: eng,
			Replicas:  ptr.To(f.desired),
			Runners:   []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 1}},
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(2))},
			}},
		},
		Status: v1beta1.InferenceReplicaStatus{CurrentRevision: old, UpdateRevision: target, InstanceStatuses: gangRollRows(f)},
	}
	ir.Status.Replicas = int32(len(ir.Status.InstanceStatuses))
	promotedReady := f.promoted
	if f.promotedUnready {
		promotedReady = 0
	}
	ir.Status.UpdatedReplicas = f.promoted
	ir.Status.UpdatedReadyReplicas = promotedReady
	ir.Status.ServingReplicas = f.desired - f.promoted - f.failed + promotedReady
	ir.Status.ReadyReplicas = ir.Status.ServingReplicas
	return ir
}

// gangRollService is the service the fixture rolls in: a group of the engine
// alone that names no budget, blueGreen or rollingUpdate, with a run open.
func gangRollService(policy v1beta1.CoordinationPolicy) *v1beta1.InferenceService {
	return batchService(batchGroupFixture{components: []v1beta1.ComponentType{v1beta1.EngineComponent}, blueGreen: policy == v1beta1.CoordinationPolicyBlueGreen}, nil)
}

// These fixtures describe progress and budgets for components that roll together.

// testScheme returns the runtime.Scheme for fake client builders in tests.
// The unavailability gate lists the Component's pods, so the core types are
// registered: a client with no pods answers the list with none.
func testScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	return scheme
}

// pinActiveRun pins the ISVC's current spec.rollout as its active rollout run
// (the state the run layer produces at run open). Gate tests pin because a
// grouped Component fails closed (RolloutHoldGatePlan) while no run is open.
// A pinned plan is inert to later spec edits, except a group's ratio rule,
// a rolling group's budgets and the group's presence, which the gates read
// from the spec while the members stay as recorded; re-pin after any other
// mutation of spec.rollout when the edit should take effect.
func pinActiveRun(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	if isvc == nil || isvc.Spec.Rollout == nil {
		return isvc
	}
	groups := make([]v1beta1.RolloutRunGroup, 0, len(isvc.Spec.Rollout.Groups))
	for i := range isvc.Spec.Rollout.Groups {
		groups = append(groups, v1beta1.RolloutRunGroup{
			Source: v1beta1.RolloutPlanSourceInline,
			Group:  *isvc.Spec.Rollout.Groups[i].DeepCopy(),
		})
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "test",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: groups},
	}}
	return isvc
}

// fakeClientForISVC creates a fake client seeded with InferenceReplica objects
// whose status is derived from the ISVC component lifecycle fixtures.
func fakeClientForISVC(isvc *v1beta1.InferenceService) client.Client {
	return fakeClientForISVCWithInstances(isvc, nil)
}

// fakeClientForISVCWithInstances is fakeClientForISVC plus per-component
// InstanceStatuses overlaid onto the derived IRs.
func fakeClientForISVCWithInstances(isvc *v1beta1.InferenceService, instancesByComponent map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus) client.Client {
	return fakeClientForISVCWithDesiredAndInstances(isvc, nil, instancesByComponent)
}

func fakeClientForISVCWithDesiredAndInstances(
	isvc *v1beta1.InferenceService,
	desiredByComponent map[v1beta1.ComponentType]*int32,
	instancesByComponent map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus,
) client.Client {
	if isvc == nil || (isvc.Status.Components == nil && len(instancesByComponent) == 0) {
		return fake.NewClientBuilder().WithScheme(testScheme()).Build()
	}
	var irs []client.Object
	covered := map[v1beta1.ComponentType]bool{}
	for c, cs := range isvc.Status.Components {
		if cs.Lifecycle == nil {
			continue
		}
		replicas := cs.Lifecycle.Replicas
		desired, specified := desiredByComponent[c]
		if !specified {
			desired = &replicas
		}
		ir := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Name:      isvc.Name + "-" + string(c),
				Namespace: isvc.Namespace,
			},
			Spec: v1beta1.InferenceReplicaSpec{
				Replicas: desired,
			},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas:           cs.Lifecycle.Replicas,
				UpdatedReplicas:    cs.Lifecycle.UpdatedReplicas,
				ServingReplicas:    cs.Lifecycle.ServingReplicas,
				CurrentRevision:    cs.Lifecycle.CurrentRevision,
				UpdateRevision:     cs.Lifecycle.UpdateRevision,
				ObservedGeneration: cs.Lifecycle.ObservedGeneration,
				Conditions:         cs.Lifecycle.Conditions,
			},
		}
		ir.Status.InstanceStatuses = instancesByComponent[c]
		irs = append(irs, ir)
		covered[c] = true
	}
	// Components with instances but no Lifecycle entry still need an IR so the
	// gate can read their instance detail. An empty overlay creates no IR.
	for c, insts := range instancesByComponent {
		if covered[c] || len(insts) == 0 {
			continue
		}
		irs = append(irs, &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Name:      isvc.Name + "-" + string(c),
				Namespace: isvc.Namespace,
			},
			Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: insts},
		})
	}
	return fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(irs...).Build()
}

func int32Ptr(v int32) *int32 { return &v }

func iosInt(v int) *intstr.IntOrString {
	x := intstr.FromInt(v)
	return &x
}

// mkUnavailFixture returns a coordinated ISVC with engine in one group
// carrying the specified MaxUnavailable budget. Caller sets
// Status.Components.
//
// v2: the surge / unavailable budget rides on a rollingUpdate group (the
// only v2 progression that carries MaxSurge / MaxUnavailable — blueGreen
// drops them). The gate path reads the resolved pacing directly and does
// not run ValidateGroupShape, so a single-Component rollingUpdate fixture
// exercises the budget math (which is what these tests pin).
func mkUnavailFixture(maxUnavail *intstr.IntOrString) *v1beta1.InferenceService {
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{
						MaxUnavailable: maxUnavail,
					},
				}},
			},
		},
	})
}

// ----------------------------------------------------------------------
// CheckSurgeGate tests — parallel of CheckUnavailabilityGate, but
// counts in-flight surge operations against the MaxSurge budget rather
// than offline pods against the MaxUnavailable budget.
// ----------------------------------------------------------------------

// mkSurgeFixture is the surge analog of mkUnavailFixture: a rollingUpdate
// group carrying the specified MaxSurge budget. Caller sets
// Status.Components. (v2: MaxSurge rides on rollingUpdate; see
// mkUnavailFixture for why a single-Component rollingUpdate fixture is the
// right gate-test shape.)
func mkSurgeFixture(maxSurge *intstr.IntOrString) *v1beta1.InferenceService {
	return pinActiveRun(&v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{{
					Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
					RollingUpdate: &v1beta1.GroupRollingUpdate{
						MaxSurge: maxSurge,
					},
				}},
			},
		},
	})
}

// A group limits how many instances may become unavailable.

// The group unavailable budget on an engine of gangs whose roll changed
// strategy while a gang surge pair stands. The operator pushed version 2
// under SurgeThenDrain and OME built one gang's replacement as a row of its
// own beside its source, the pair ratio_surge_budget_test.go describes. The
// operator then changed the update strategy to RecreatePod, so every later
// start takes a gang out of rotation and asks the unavailable budget. That
// budget is a share of the Instance count the spec asks for, so the extra
// row must not widen it: 4 gangs at 25 percent lose one gang at a time, and
// 3 of the 4 keep serving, whether the replica publishes 4 rows or 5.

// drainFirstGangRoll is gangRollReplica after the strategy change: the rows
// as the surge wrote them, the spec now asking for RecreatePod. With
// replacementServing the open pairs' replacement gangs serve beside their
// sources, the moment before the old gangs leave, and the replica counts
// them as serving.
func drainFirstGangRoll(f gangRollFixture, replacementServing bool) *v1beta1.InferenceReplica {
	ir := gangRollReplica(f)
	ir.Spec.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}
	if !replacementServing {
		return ir
	}
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		if row.Operation == nil || row.Operation.Step != workloadtypes.UpdateStepGangSurgeTarget {
			continue
		}
		row.ReadyPodCount, row.ServingPodCount, row.AvailablePodCount = gangPods, gangPods, gangPods
		ir.Status.ServingReplicas++
		ir.Status.ReadyReplicas++
	}
	return ir
}

// Configuration tests run in groups of a bounded size.

// RunConfigurations reads each configuration in input order after its group finishes.
// A group holds at most four results in a normal run and sixteen in a full run.
func RunConfigurations[C, R any](t *testing.T, configs []C, full bool, name func(C) string, run func(*testing.T, int, C) R, record func(C, R)) {
	t.Helper()
	size := 4
	if full {
		size = 16
	}
	for start := 0; start < len(configs); start += size {
		group := configs[start:min(start+size, len(configs))]
		results := make([]*R, len(group))
		t.Run(fmt.Sprintf("group-%d", start/size+1), func(t *testing.T) {
			for i, cfg := range group {
				t.Run(name(cfg), func(t *testing.T) {
					t.Parallel()
					result := run(t, start+i, cfg)
					results[i] = &result
				})
			}
		})
		for i, result := range results {
			if result != nil {
				record(group[i], *result)
			}
		}
	}
}

// Traffic follows the endpoints listed for each revision.

// listedEndpoints is the EndpointSlice the endpoints controller keeps for
// the routed Service of one revision: every pod given is a Ready endpoint.
func listedEndpoints(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, pods ...*corev1.Pod) *discoveryv1.EndpointSlice {
	service := PerRevisionServiceName(prefixFor(isvc, component), component, revisionHash)
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      service + "-abc12",
			Namespace: isvc.Namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
	for i, pod := range pods {
		ready := true
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0." + strconv.Itoa(i+1)},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name},
		})
	}
	return slice
}

// instancePod is a Running, PodReady pod of one Instance on one revision.
func instancePod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, idx int, ordinal int) *corev1.Pod {
	pod := buildPod(isvc, component, revisionHash, idx).(*corev1.Pod)
	pod.Name = pod.Name + "-" + strconv.Itoa(ordinal)
	pod.Labels[query.LabelInstanceIdx] = strconv.Itoa(idx)
	return pod
}

// An idle coordination pass has an allocation budget.

const (
	// passFleetDecodedRows is the row bound the production decoder carries
	// (omenativeStatus.maxDecodedInstances).
	passFleetDecodedRows = 20000
	// passFleetHash is the one revision every Instance of a service at rest runs.
	passFleetHash = "6f1ed002"
	// passFleetNodes is how many nodes the pods spread over.
	passFleetNodes = 500
	// passFleetEndpointsPerSlice is the endpoint controller's slice size.
	passFleetEndpointsPerSlice = 100
	passFleetNamespace         = "serving"
	passFleetServiceName       = "chat-model"
)

// passFleetMember is one Component of the service: its Instance count and
// the worker pods each Instance runs beside its leader (0 is a single pod).
type passFleetMember struct {
	component v1beta1.ComponentType
	instances int
	workers   int
}

func (m passFleetMember) podsPerInstance() int32 {
	return int32(1 + m.workers)
}

func (m passFleetMember) runners() []v1beta1.Runner {
	if m.workers == 0 {
		return []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	}
	return []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: int32(m.workers)}}
}

// passFleetPods is the pods of one member as the manager's cache holds
// them: Running, Ready and serving, each on a node, with the labels the
// engine renders and the fields a served pod carries.
func passFleetPods(isvc *v1beta1.InferenceService, replica *v1beta1.InferenceReplica, member passFleetMember) []*corev1.Pod {
	component := v1beta1convert.ComponentTypeToWorkload(member.component)
	created := irstatustest.TimePlus(-time.Hour)
	owner := *metav1.NewControllerRef(replica, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))
	pods := make([]*corev1.Pod, 0, member.instances*int(member.podsPerInstance()))
	for index := 0; index < member.instances; index++ {
		for _, runner := range member.runners() {
			for ordinal := int32(0); ordinal < runner.Size; ordinal++ {
				serial := len(pods)
				name := query.PodName(isvc.Name, component, int32(index), string(runner.Name), ordinal)
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: isvc.Namespace, UID: types.UID(name + "-uid"), ResourceVersion: "1", CreationTimestamp: created,
						Labels: map[string]string{
							constants.InferenceServicePodLabelKey: isvc.Name,
							constants.OMEComponentLabel:           string(member.component),
							query.LabelInstanceIdx:                strconv.Itoa(index),
							query.LabelInstanceIncarnation:        "1",
							query.LabelRunner:                     string(runner.Name),
							query.LabelManagedBy:                  query.ManagedByOMENative,
							query.LabelPodOrdinal:                 strconv.Itoa(int(ordinal)),
							query.LabelRevisionHash:               passFleetHash,
						},
						OwnerReferences: []metav1.OwnerReference{owner},
					},
					Spec: corev1.PodSpec{
						NodeName: fmt.Sprintf("node-%d", serial%passFleetNodes),
						Containers: []corev1.Container{{
							Name:  constants.MainContainerName,
							Image: "registry.example.com/serving/engine:1.2.3",
							Ports: []corev1.ContainerPort{{Name: servingPortName, ContainerPort: 8000, Protocol: corev1.ProtocolTCP}},
						}},
					},
					Status: corev1.PodStatus{
						Phase:     corev1.PodRunning,
						PodIP:     fmt.Sprintf("10.%d.%d.%d", (serial/65536)%256, (serial/256)%256, serial%256),
						StartTime: &created,
						Conditions: []corev1.PodCondition{
							{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: created},
							{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: created},
							{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: created},
						},
						ContainerStatuses: []corev1.ContainerStatus{{
							Name:  constants.MainContainerName,
							Ready: true,
							State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: created}},
						}},
					},
				}
				if member.workers > 0 {
					pod.Labels[query.LabelPodGroup] = query.PodGroupName(isvc.Name, component, int32(index))
				}
				pods = append(pods, pod)
			}
		}
	}
	return pods
}

// passCache stands in for the manager's cached client: it serves each
// Component's pods through the OMENative pod index, the replicas, the
// ControllerRevisions and the per-revision Services, keeps what a pass
// creates or updates, and counts what it served. A read is a deep copy of
// the held object, as the informer cache answers it, unless the read asks
// for the cache's own objects (client.UnsafeDisableDeepCopy). The pass that
// stands the service up creates the Services through it; a pass at rest
// writes nothing. Every object lives in the one namespace of the fixture.
type passCache struct {
	client.Client
	objects map[passStoreKey]client.Object
	// pods is every Component's pods under the Component's index value.
	pods          map[string][]*corev1.Pod
	reads, writes int64
	// podsListed counts the pods the pod lists handed out; podsCopied the
	// ones handed out as deep copies.
	podsListed, podsCopied int64
}

// passStoreKey names one held object by its type, namespace and name.
type passStoreKey struct {
	kind, namespace, name string
}

func passStoreKeyOf(obj client.Object, namespace, name string) passStoreKey {
	return passStoreKey{kind: fmt.Sprintf("%T", obj), namespace: namespace, name: name}
}

func newPassCache() *passCache {
	return &passCache{objects: map[passStoreKey]client.Object{}, pods: map[string][]*corev1.Pod{}}
}

func (c *passCache) put(obj client.Object) {
	c.objects[passStoreKeyOf(obj, obj.GetNamespace(), obj.GetName())] = obj.DeepCopyObject().(client.Object)
}

// passUncopied reads the deep-copy switch of a read's options.
func passUncopied(disableDeepCopy *bool) bool {
	return disableDeepCopy != nil && *disableDeepCopy
}

func (c *passCache) Get(_ context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.reads++
	stored, ok := c.objects[passStoreKeyOf(obj, key.Namespace, key.Name)]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: fmt.Sprintf("%T", obj)}, key.Name)
	}
	options := client.GetOptions{}
	options.ApplyOptions(opts)
	if passUncopied(options.UnsafeDisableDeepCopy) {
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(stored).Elem())
		return nil
	}
	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(stored.DeepCopyObject()).Elem())
	return nil
}

// List answers a Component's pod list through the index, and the Service
// lists of the namespace under a label selector, in name order.
func (c *passCache) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.reads++
	var options client.ListOptions
	options.ApplyOptions(opts)
	switch l := list.(type) {
	case *corev1.PodList:
		return c.listPods(l, options)
	case *corev1.ServiceList:
		l.Items = passStoredItems[corev1.Service](c, options)
		return nil
	default:
		return fmt.Errorf("the cache stand-in lists pods and Services only, not %T", list)
	}
}

// listPods answers the pod list of one Component through the OMENative pod
// index, as the manager's cache answers it: a copy of every pod, or the
// held pods themselves when the read asks for them.
func (c *passCache) listPods(l *corev1.PodList, options client.ListOptions) error {
	if options.FieldSelector == nil {
		return fmt.Errorf("the cache stand-in serves pod lists through the %s index only", query.OMENativePodIndexField)
	}
	value, ok := options.FieldSelector.RequiresExactMatch(query.OMENativePodIndexField)
	if !ok {
		return fmt.Errorf("the cache stand-in has no index for the field selector %q", options.FieldSelector)
	}
	held := c.pods[value]
	c.podsListed += int64(len(held))
	l.Items = make([]corev1.Pod, len(held))
	uncopied := passUncopied(options.UnsafeDisableDeepCopy)
	for i, pod := range held {
		if uncopied {
			l.Items[i] = *pod
			continue
		}
		l.Items[i] = *pod.DeepCopy()
		c.podsCopied++
	}
	return nil
}

// passStoredItems is the held objects of one type in the namespace the
// options name, matching their label selector, copied and in name order.
func passStoredItems[T any, PT interface {
	*T
	client.Object
}](c *passCache, options client.ListOptions) []T {
	var items []T
	for key, stored := range c.objects {
		obj, ok := stored.(PT)
		if !ok || key.namespace != options.Namespace {
			continue
		}
		if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(obj.GetLabels())) {
			continue
		}
		items = append(items, *obj.DeepCopyObject().(PT))
	}
	slices.SortFunc(items, func(a, b T) int { return strings.Compare(PT(&a).GetName(), PT(&b).GetName()) })
	return items
}

func (c *passCache) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	c.writes++
	if _, exists := c.objects[passStoreKeyOf(obj, obj.GetNamespace(), obj.GetName())]; exists {
		return apierrors.NewAlreadyExists(schema.GroupResource{Resource: fmt.Sprintf("%T", obj)}, obj.GetName())
	}
	obj.SetResourceVersion("1")
	c.put(obj)
	return nil
}

func (c *passCache) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	c.writes++
	if _, exists := c.objects[passStoreKeyOf(obj, obj.GetNamespace(), obj.GetName())]; !exists {
		return apierrors.NewNotFound(schema.GroupResource{Resource: fmt.Sprintf("%T", obj)}, obj.GetName())
	}
	c.put(obj)
	return nil
}

func (c *passCache) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	c.writes++
	return fmt.Errorf("the cache stand-in takes no patch of %T %s", obj, obj.GetName())
}

func (c *passCache) Delete(_ context.Context, obj client.Object, _ ...client.DeleteOption) error {
	c.writes++
	delete(c.objects, passStoreKeyOf(obj, obj.GetNamespace(), obj.GetName()))
	return nil
}

// The controller records events and conditions as group observations change.

// These fixtures use one reader for the replica's spec and status.
func buildGroupObservation(ctx context.Context, reads client.Reader, isvc *v1beta1.InferenceService, group ResolvedGroup, pods map[v1beta1.ComponentType]map[string]int32) (GroupObservation, error) {
	return (ReconcileInputs{ISVC: isvc}).buildGroupObservation(ctx, reads, group, pods)
}

// These fixtures build services, replicas, and pods for a coordination pass.

// perRevisionServiceFixture builds a per-revision Service carrying the labels
// gcOrphanedPerRevisionServices selects on, so the sweep can find it.
func perRevisionServiceFixture(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash, name string) runtime.Object {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: isvc.Namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               revisionHash,
			},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               revisionHash,
			},
		},
	}
}

func testOMENativeISVC() *v1beta1.InferenceService {
	isvc := testReconcilerISVC()
	isvc.Spec.Engine = &v1beta1.EngineSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	return isvc
}

func testReconcilerISVC() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama",
			Namespace: "prod",
			UID:       types.UID("llama-uid"),
		},
	}
}

func testOMENativeModes(components ...v1beta1.ComponentType) map[v1beta1.ComponentType]constants.DeploymentModeType {
	modes := make(map[v1beta1.ComponentType]constants.DeploymentModeType, len(components))
	for _, component := range components {
		modes[component] = constants.OMENative
	}
	return modes
}

// buildPod returns a Running+Ready pod (the realistic steady state):
// the traffic writer weighs only READY pods, so a status-less fixture
// would carry zero weight.
func buildPod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, idx int) runtime.Object {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName(isvc.Name, component, idx),
			Namespace: isvc.Namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               revisionHash,
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func podName(isvc string, component v1beta1.ComponentType, idx int) string {
	return isvc + "-" + string(component) + "-pod-" + strconv.Itoa(idx)
}

func testClient(objs ...runtime.Object) client.Client {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).Build()
}

// ratioGroup is the two-member RatioBalanced group the reference tests read.
func ratioGroup(components ...v1beta1.ComponentType) ResolvedGroup {
	return ResolvedGroup{
		Name:       "0",
		Components: components,
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
		Pacing: v1beta1.CoordinationPacing{
			Type: v1beta1.CoordinationPacingRatioBalanced,
		},
	}
}

// failingIRClient wraps a client.Client and fails every InferenceReplica
// Get with a non-NotFound error, modeling a flaky apiserver / cache read.
// Everything else (pods, Services) passes through.
type failingIRClient struct {
	client.Client
}

func (c *failingIRClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceReplica); ok {
		return errors.New("simulated apiserver failure")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// chainMemberIR is one chain member's replica with two Instances on the
// running revision, its current and update revisions by hash, and a Ready
// condition in the given state since the given instant. The rows and the
// counters follow the condition: Ready rows while it is True, Pending rows
// and no Ready pod otherwise. The parent-generation annotation matches the
// service, so the replica-side gate reads the replica as fresh.
func chainMemberIR(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, currentHash, updateHash, runningHash string, ready metav1.ConditionStatus, since time.Time) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name: irprojector.InferenceReplicaName(isvc.Name, c), Namespace: isvc.Namespace,
			Annotations: parentGenAnnotation(isvc.Generation),
		},
		Spec: v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(2)},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas:        2,
			CurrentRevision: isvc.Name + "-" + string(c) + "-" + currentHash,
			UpdateRevision:  isvc.Name + "-" + string(c) + "-" + updateHash,
		},
	}
	setChainMemberRows(ir, runningHash, ready, since)
	return ir
}

// setChainMemberRows writes a chain member's rows, counters and Ready
// condition for the given readiness: every Instance Ready on the running
// revision while the condition is True, Pending with no Ready pod otherwise.
func setChainMemberRows(ir *v1beta1.InferenceReplica, runningHash string, ready metav1.ConditionStatus, since time.Time) {
	running := ir.Name + "-" + runningHash
	phase, n := v1beta1.OMENativeInstanceReady, int32(2)
	if ready != metav1.ConditionTrue {
		phase, n = v1beta1.OMENativeInstancePending, 0
	}
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = n, n, n
	ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = 0, 0
	if running == ir.Status.UpdateRevision {
		ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = 2, n
	}
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: phase, RunningRevision: running},
		{Index: 1, Phase: phase, RunningRevision: running},
	}
	reason := "AllInstancesReady"
	if ready != metav1.ConditionTrue {
		reason = "NoInstanceReady"
	}
	ir.Status.Conditions = []metav1.Condition{{Type: conditionReady, Status: ready, Reason: reason, LastTransitionTime: metav1.NewTime(since)}}
}

// setChainMemberReadiness rewrites a stored chain member's readiness: its
// rows, counters and Ready condition, as the replica controller publishes
// them when every pod leaves rotation or serves again.
func setChainMemberReadiness(ctx context.Context, t *testing.T, c client.Client, ir *v1beta1.InferenceReplica, runningHash string, ready metav1.ConditionStatus, since time.Time) {
	t.Helper()
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), live); err != nil {
		t.Fatalf("read replica %s: %v", ir.Name, err)
	}
	setChainMemberRows(live, runningHash, ready, since)
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("write replica %s: %v", ir.Name, err)
	}
}

// chainPods are the two pods of each chain member on the given revision.
func chainPods(isvc *v1beta1.InferenceService, decoderHash, engineHash string) []runtime.Object {
	return []runtime.Object{
		buildPod(isvc, v1beta1.DecoderComponent, decoderHash, 0), buildPod(isvc, v1beta1.DecoderComponent, decoderHash, 1),
		buildPod(isvc, v1beta1.EngineComponent, engineHash, 0), buildPod(isvc, v1beta1.EngineComponent, engineHash, 1),
	}
}

// sequentialChainPass runs one coordination pass over a chain at the given
// offset from t0 and checks the composite phase the group writes.
func sequentialChainPass(ctx context.Context, t *testing.T, isvc *v1beta1.InferenceService, c client.Client, t0 time.Time, at time.Duration, want string) {
	t.Helper()
	in := ReconcileInputs{ISVC: isvc, Client: c, Reader: c, Now: t0.Add(at), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent)}
	if _, err := Reconcile(ctx, in); err != nil {
		t.Fatalf("pass at t+%s: %v", at, err)
	}
	if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) != 1 {
		t.Fatalf("pass at t+%s: expected one group entry; got %+v", at, isvc.Status.RolloutCoordination)
	}
	if got := isvc.Status.RolloutCoordination.Groups[0].CompositePhase; got != want {
		t.Fatalf("at t+%s the group reads %q, want %q (message %q)", at, got, want, isvc.Status.RolloutCoordination.Groups[0].Message)
	}
}

// These fixtures set the order and readiness of members in a sequential rollout.

// parentGenAnnotation builds the projector's parent-generation stamp for a
// fake IR.
func parentGenAnnotation(gen int64) map[string]string {
	return map[string]string{
		constants.InferenceReplicaParentGenerationAnnotationKey: strconv.FormatInt(gen, 10),
	}
}

// --- CheckSequentialGate ---

// mkSequentialFixture returns an ISVC declared with one Sequential
// coordination group [decoder, engine]. Caller can then mutate
// Status.Components and Status.RolloutCoordination to model the
// scenario under test.
func mkSequentialFixture(name string, soak time.Duration) *v1beta1.InferenceService {
	// v2: Sequential-across-Components is a RUN of single-Component
	// blueGreen groups, one per Component, in list order. ResolveGroups
	// collapses that run back into a single Sequential ResolvedGroup whose
	// Order is the Components in list order (and whose Soak is the max of
	// the per-group soaks).
	isvc := &v1beta1.InferenceService{
		Spec: v1beta1.InferenceServiceSpec{
			Rollout: &v1beta1.RolloutSpec{
				Groups: []v1beta1.RolloutGroup{
					{
						Components: []v1beta1.ComponentType{v1beta1.DecoderComponent},
						BlueGreen:  &v1beta1.GroupBlueGreen{},
					},
					{
						Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
						BlueGreen:  &v1beta1.GroupBlueGreen{},
					},
				},
			},
		},
	}
	if soak > 0 {
		// Inter-Component soak rides on the group(s); collapseSequential
		// takes the max across the run.
		isvc.Spec.Rollout.Groups[0].Soak = &metav1.Duration{Duration: soak}
	}
	isvc.Name = name
	return pinActiveRun(isvc)
}

// sequentialChainISVC is the decoder-then-engine chain of
// mkSequentialFixture with the given wait after the decoder, as the
// coordination pass reads it: the namespace and uid of the pass fixtures,
// both Components OMENative, and an open run holding the plan, so the
// replica-side gate answers too.
func sequentialChainISVC(wait time.Duration) *v1beta1.InferenceService {
	base := testOMENativeISVC()
	isvc := mkSequentialFixture(base.Name, wait)
	isvc.Namespace, isvc.UID = base.Namespace, base.UID
	isvc.Spec.Engine = base.Spec.Engine
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
	}
	return isvc
}

// seqIR builds an InferenceReplica carrying the instance-level status
// the desired-shape convergence check reads (Replicas + InstanceStatuses)
// on top of the revision names. Namespace is empty to match the
// namespace-less fixtures: DecodedComponentIRFor keys the read by the
// service's namespace, "" here.
// The recorded parent generation is the fixture service's, as the
// projector writes it, so the replica reads as projected for the service.
func seqIR(isvcName string, c v1beta1.ComponentType, currentHash, updateHash string, replicas int32, insts []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:        isvcName + "-" + string(c),
			Annotations: parentGenAnnotation(0),
		},
		Status: v1beta1.InferenceReplicaStatus{
			CurrentRevision:  isvcName + "-" + string(c) + "-" + currentHash,
			UpdateRevision:   isvcName + "-" + string(c) + "-" + updateHash,
			Replicas:         replicas,
			InstanceStatuses: insts,
		},
	}
}

// revName is the <isvcName>-<component>-<hash> ControllerRevision-name
// shape query.RevisionFromName splits to compare hashes.
func revName(isvcName string, c v1beta1.ComponentType, hash string) string {
	return isvcName + "-" + string(c) + "-" + hash
}

// =============================================================================
// Test helpers
// =============================================================================

func drainEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	n := len(sub)
	for i := 0; i+n <= len(s); i++ {
		if s[i:i+n] == sub {
			return i
		}
	}
	return -1
}

// These fixtures describe the Services and ports for a model revision.

func checkSelector(t *testing.T, sel map[string]string, isvc, component, hash string) {
	t.Helper()
	if sel[constants.InferenceServicePodLabelKey] != isvc {
		t.Errorf("selector inferenceservice: got %q want %q", sel[constants.InferenceServicePodLabelKey], isvc)
	}
	if sel[constants.OMEComponentLabel] != component {
		t.Errorf("selector component: got %q want %q", sel[constants.OMEComponentLabel], component)
	}
	if sel[query.LabelRevisionHash] != hash {
		t.Errorf("selector revision-hash: got %q want %q", sel[query.LabelRevisionHash], hash)
	}
	if sel[query.LabelManagedBy] != query.ManagedByOMENative {
		t.Errorf("selector managed-by: got %q want %q", sel[query.LabelManagedBy], query.ManagedByOMENative)
	}
}

func checkOwnerRef(t *testing.T, svc *corev1.Service, isvc *v1beta1.InferenceService) {
	t.Helper()
	if len(svc.OwnerReferences) != 1 {
		t.Fatalf("OwnerReferences: got %d want 1", len(svc.OwnerReferences))
	}
	ref := svc.OwnerReferences[0]
	if ref.Name != isvc.Name || ref.Kind != "InferenceService" {
		t.Errorf("OwnerRef target: got Kind=%q Name=%q", ref.Kind, ref.Name)
	}
	if ref.Controller == nil || !*ref.Controller {
		t.Errorf("Controller flag: want true, got %v", ref.Controller)
	}
}

func routingSelectorMatches(selector, podLabels map[string]string) bool {
	return labels.SelectorFromSet(selector).Matches(labels.Set(podLabels))
}

func testISVC() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-70b",
			Namespace: "prod",
			UID:       types.UID("llama-70b-uid"),
		},
	}
}

// runnerPorts is the port set a typical serving template declares: an `http`
// listener alongside a distributed-init port.
func runnerPorts() []corev1.ContainerPort {
	return []corev1.ContainerPort{
		{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP},
		{Name: "dist", ContainerPort: 5000, Protocol: corev1.ProtocolTCP},
	}
}

// testComponentRunnerPorts mirrors what the controller threads in: the
// effective serving ports of every Component the coordination layer may touch.
func testComponentRunnerPorts() map[v1beta1.ComponentType][]corev1.ContainerPort {
	return map[v1beta1.ComponentType][]corev1.ContainerPort{
		v1beta1.EngineComponent:  runnerPorts(),
		v1beta1.DecoderComponent: runnerPorts(),
		v1beta1.RouterComponent:  runnerPorts(),
	}
}

func fakeClient(initObjs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(initObjs...).Build()
}

// These helpers read why a group has spent its unavailable budget.

// unavailableHold asks the group's unavailable budget gate alone, off the
// engine's replica as given, about one more drain-first start with inFlight
// Instances already taken this pass.
func unavailableHold(t *testing.T, isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica, inFlight int32) (bool, string) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(ir).Build()
	return ResolveGateContext(t.Context(), c, isvc, v1beta1.EngineComponent).CheckUnavailability(inFlight)
}
