package workload_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"maps"
	"math"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

// Replacing gang members that the scheduler cannot place.

// Two gangs of one leader and one worker serve version 1 under
// SurgeThenDrain with maxSurge 1 and maxUnavailable 0, and the cluster has
// no room for one more gang. The operator pushes version 2. OME builds the
// replacement gang at a new index, the scheduler refuses both of its pods,
// and the two old gangs keep serving. Inside the placement grace no row
// reads Failed. Once the grace has passed OME ends the attempt: the
// replacement's row reads Failed naming the scheduler's message, version 2
// is charged no retry record, and within a few passes both replacement pods
// are marked for deletion on the grace a retired replacement is given, and are gone.
// While the Failed row stands no second wait is recorded on it and no
// further InstanceFailed is raised. The source returns Ready on version 1
// and a fresh replacement gang is built while the room is still gone; once
// the room is back the roll finishes with both gangs on version 2.
//
// Cells: instance/Update/Surge/pod.unschedulable[target]/before, instance/Update/GangSurgeTarget/pod.unschedulable[target]/before, instance/Failed/GangSurge/pod.unschedulable[target]/before, instance/Failed/GangSurgeTarget/pod.unschedulable[target]/before
func TestUnplaceableGangSurge_PastTheGraceTheReplacementIsRetiredAndRebuilt(t *testing.T) {
	const noRoom = "0/10 nodes are available: no domain has room for the gang."
	h := newRecoveryHarness(t, true)
	h.atomicStatus = true
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = 2
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.unschedulableGrace = 2 * time.Minute
	h.retiredReplacementGrace = 10 * time.Second
	h.podGrace = 10 * time.Minute
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("two gangs never settled on version 1")
	}

	// oldGangsServe is the promise the surge makes while the room is gone:
	// the four version 1 pods stay in rotation.
	oldGangsServe := func() {
		t.Helper()
		serving := h.servingPods()
		if len(serving) != 4 {
			h.dumpState("serving set")
			t.Fatalf("%d pod(s) serving while the room is gone, want the four version 1 pods", len(serving))
		}
		for _, pod := range serving {
			if pod.Spec.Containers[0].Image != goodImage {
				t.Fatalf("pod %s serves on %s while the room is gone, want version 1", pod.Name, pod.Spec.Containers[0].Image)
			}
		}
	}
	// pair finds the gang surge in flight: the source row that claims a
	// surge index and the replacement's row at that index.
	pair := func() (source, replacementRow *workloadtypes.InstanceStatus) {
		rows := h.irStatuses()
		for i := range rows {
			op := rows[i].Operation
			if op != nil && op.Type == workloadtypes.InstanceOperationUpdate && op.SurgeIndex != nil {
				source = &rows[i]
			}
		}
		if source != nil {
			replacementRow = h.instance(*source.Operation.SurgeIndex)
		}
		return source, replacementRow
	}

	h.holdPlacement(noRoom)
	h.setTarget(h.revFixed, fixedImage)
	var surgeIdx int32
	held := func() bool {
		_, replacementRow := pair()
		if replacementRow == nil || replacementRow.Operation == nil || replacementRow.Operation.Waiting != workloadtypes.WaitingReasonUnschedulable {
			return false
		}
		surgeIdx = replacementRow.Index
		return len(h.podsOf(surgeIdx)) == 2
	}
	if !h.runWithInvariant(12, held, oldGangsServe) {
		h.dumpState("push with no room")
		t.Fatalf("the replacement gang was never refused placement with the wait recorded on its row")
	}
	replacement := h.podsOf(surgeIdx)
	_, refusedSince, refused := workloadtypes.PodUnschedulable(replacement[0])
	if !refused {
		t.Fatalf("replacement pod %s is not one the scheduler refused", replacement[0].Name)
	}

	// Inside the grace the wait is no failure; past it the replacement's
	// row reads Failed.
	replacementRowFailed := func() bool {
		replacementRow := h.instance(surgeIdx)
		return replacementRow != nil && replacementRow.Phase == workloadtypes.InstancePhaseFailed
	}
	if !h.runWithInvariant(10, replacementRowFailed, func() {
		oldGangsServe()
		for _, row := range h.irStatuses() {
			if waited := h.clk.Now().Sub(refusedSince.Time); row.Phase == workloadtypes.InstancePhaseFailed && waited <= h.unschedulableGrace {
				t.Fatalf("Instance %d read Failed %s into a placement grace of %s", row.Index, waited, h.unschedulableGrace)
			}
		}
	}) {
		h.dumpState("past the grace")
		t.Fatalf("the replacement's row never read Failed after the placement grace")
	}
	replacementRow := h.instance(surgeIdx)
	if replacementRow.LastFailure == nil || replacementRow.LastFailure.Reason != workloadtypes.WaitingReasonUnschedulable || !strings.Contains(replacementRow.LastFailure.Message, noRoom) {
		t.Fatalf("the Failed replacement row does not name the scheduler's wait: %+v", replacementRow.LastFailure)
	}
	written := *replacementRow.LastFailure
	warnings := len(h.failedWarnings)
	if warnings == 0 || !strings.Contains(h.failedWarnings[warnings-1], noRoom) {
		t.Fatalf("no InstanceFailed warning names the scheduler's message: %v", h.failedWarnings)
	}
	noCharge := func(moment string) {
		t.Helper()
		block := h.findBlock(h.revFixed.Name)
		if block != nil && (block.AttemptsStarted != 0 || block.State == workloadtypes.RetryBlockBackoff || block.State == workloadtypes.RetryBlockHeld) {
			t.Fatalf("%s: version 2 was charged for a shortage of nodes: %+v", moment, block)
		}
	}
	noCharge("at the Failed write")
	if source, _ := pair(); source != nil {
		t.Logf("source row at the Failed write: phase=%s step=%s record=%+v", source.Phase, source.Operation.Step, source.LastFailure)
	}

	// podState reads one of the first replacement's pods as the apiserver
	// holds it now.
	podState := func(p *corev1.Pod) (deleting, gone bool) {
		t.Helper()
		pod := &corev1.Pod{}
		err := h.c.Get(h.ctx, client.ObjectKeyFromObject(p), pod)
		if apierrors.IsNotFound(err) {
			return true, true
		}
		if err != nil {
			t.Fatalf("get %s: %v", p.Name, err)
		}
		return pod.DeletionTimestamp != nil, false
	}
	// recordKept is what must hold while the ended attempt's pods are
	// retired: the old gangs serve, the Failed row keeps the record the
	// grace wrote, and InstanceFailed is not raised again.
	recordKept := func() {
		t.Helper()
		oldGangsServe()
		standing := false
		for _, p := range replacement {
			if _, gone := podState(p); !gone {
				standing = true
			}
		}
		if row := h.instance(surgeIdx); standing && row != nil {
			if row.Phase != workloadtypes.InstancePhaseFailed || row.LastFailure == nil || !sameTermination(*row.LastFailure, written) {
				t.Fatalf("the Failed replacement row was rewritten while its pods were retired: phase %s, record %+v, want %+v", row.Phase, row.LastFailure, written)
			}
		}
		if len(h.failedWarnings) != warnings {
			t.Fatalf("InstanceFailed was raised again while the ended attempt was retired: %v", h.failedWarnings[warnings:])
		}
	}
	retired := func() bool {
		for _, p := range replacement {
			if deleting, _ := podState(p); !deleting {
				return false
			}
		}
		return true
	}
	if !h.runWithInvariant(3, retired, recordKept) {
		h.dumpState("after the Failed write")
		t.Fatalf("the replacement's pods were not marked for deletion within three passes of the Failed write: the ended attempt's pods are kept and waited on")
	}
	gone := func() bool {
		for _, p := range replacement {
			if _, g := podState(p); !g {
				return false
			}
		}
		return true
	}
	if !h.runWithInvariant(3, gone, recordKept) {
		h.dumpState("retiring the replacement")
		t.Fatalf("the retired replacement's pods outlived the grace a retired replacement is given, %s", h.retiredReplacementGrace)
	}

	// The pair ends: the source returns Ready on version 1 and the roll
	// opens a fresh attempt with new pods, still refused while the room is
	// gone, and still at no charge to version 2.
	if !h.runWithInvariant(4, func() bool { return h.sawEvent(workloadtypes.EventReason("GangSurgeAbandoned")) }, oldGangsServe) {
		h.dumpState("after the retirement")
		t.Fatalf("the pair never ended with the GangSurgeAbandoned event; events = %v", h.events)
	}
	first := map[ktypes.UID]struct{}{}
	for _, p := range replacement {
		first[p.UID] = struct{}{}
	}
	rebuilt := func() bool {
		_, replacementRow := pair()
		if replacementRow == nil {
			return false
		}
		pods := h.podsOf(replacementRow.Index)
		if len(pods) != 2 {
			return false
		}
		for _, p := range pods {
			if _, old := first[p.UID]; old {
				return false
			}
		}
		return true
	}
	if !h.runWithInvariant(8, rebuilt, oldGangsServe) {
		h.dumpState("fresh attempt")
		t.Fatalf("no fresh replacement gang was built after the ended attempt was retired")
	}
	noCharge("at the fresh attempt")

	h.releasePlacement()
	if !h.run(60, func() bool { return h.settledOn(h.revFixed, 2) }) {
		h.dumpState("after the room came back")
		t.Fatalf("the roll did not finish on version 2 once the gang could be placed")
	}
	if len(h.heldWarnings) != 0 {
		t.Fatalf("version 2 was held for a shortage of nodes: %v", h.heldWarnings)
	}
}

// sameTermination reports whether two failure records name the same pod,
// container, reason, message and moment.
func sameTermination(a, b workloadtypes.InstanceTermination) bool {
	return a.PodName == b.PodName && a.ContainerName == b.ContainerName && a.Reason == b.Reason &&
		a.Message == b.Message && a.Time.Equal(&b.Time)
}

// A replacement gang has taken over serving and the old gang has left
// rotation. One member of the replacement is lost while the cluster has no
// room for one more pod: the rebuilt member is refused by the scheduler and
// the Instance serves nothing meanwhile. Inside the placement grace nothing
// reads Failed. Once the grace has passed OME ends the attempt once, naming
// the scheduler's message, and charges version 2 nothing beyond the loss it
// already counted. The refused member is marked for deletion within the
// grace a retired replacement is given and is gone; the placed member keeps
// its placement; a fresh member is built as the next attempt while the room
// is still gone, and no further InstanceFailed is raised before that
// attempt's own grace has passed. A second grace ends the fresh attempt the
// same way. Once the room is back the member is placed and the roll
// finishes on version 2.
//
// The old gang cannot return to serving: it left rotation when the
// replacement took over. The one outcome that keeps the Instance's placed
// members is to rebuild the one member that has no placement.
//
// Cells: instance/Update/SurgeDrain/pod.unschedulable[target]/before, instance/Update/GangSurgeTarget/pod.unschedulable[target]/before, instance/Failed/GangSurgeDrain/pod.unschedulable[target]/before, instance/Failed/GangSurgeTarget/pod.unschedulable[target]/before
func TestGangSurgePastTakeover_UnplaceableRebuiltMemberIsRetiredAndRebuiltPastTheGrace(t *testing.T) {
	const noRoom = "0/10 nodes are available: no domain has room for one more member."
	h, surgeIdx := gangSurgeHandedOver(t)
	h.unschedulableGrace = 2 * time.Minute
	h.retiredReplacementGrace = 10 * time.Second
	leader := h.podOf(surgeIdx, "leader").UID
	before := *h.instance(0).Operation

	h.holdPlacement(noRoom)
	h.loseRunner(surgeIdx, "worker")
	h.step()
	h.requireAttemptClosedByLoss(surgeIdx, 1)
	if !h.run(10, h.rearmedRebuild(1)) {
		h.dumpState("lost member")
		t.Fatalf("the lost member was not rebuilt after the loss")
	}
	h.requireFreshWindow(before)

	// member is the replacement's worker as the apiserver holds it now, nil
	// while no live one exists.
	member := func() *corev1.Pod {
		for _, pod := range h.podsOf(surgeIdx) {
			if pod.Labels[query.LabelRunner] == "worker" {
				return pod
			}
		}
		return nil
	}
	// leaderStands is the promise every step below keeps: the placed member
	// keeps its placement and its name, whatever happens to the other.
	leaderStands := func() {
		t.Helper()
		for _, pod := range h.podsOf(surgeIdx) {
			if pod.Labels[query.LabelRunner] == "leader" && pod.UID == leader {
				return
			}
		}
		h.dumpState("leader")
		t.Fatalf("the placed leader was removed along with the member that had no placement")
	}
	tokenOn := func(idx int32) bool {
		row := h.instance(idx)
		return row != nil && row.Operation != nil && row.Operation.Waiting == workloadtypes.WaitingReasonUnschedulable
	}
	refused := func() bool {
		pod := member()
		if pod == nil {
			return false
		}
		_, _, ok := workloadtypes.PodUnschedulable(pod)
		return ok && (tokenOn(surgeIdx) || tokenOn(0))
	}
	if !h.runWithInvariant(8, refused, leaderStands) {
		h.dumpState("rebuilt member with no room")
		t.Fatalf("the rebuilt member was never refused placement with the wait recorded on the pair")
	}
	first := member()
	_, refusedSince, _ := workloadtypes.PodUnschedulable(first)
	// From here deletes linger as Terminating for the pod's own grace, so a
	// retirement on the shorter grace a retired replacement is given can be
	// told from a plain delete.
	h.podGrace = 10 * time.Minute

	warnings := len(h.failedWarnings)
	charged := h.findBlock(h.revFixed.Name)
	if charged == nil || charged.AttemptsStarted != 1 {
		t.Fatalf("the loss is not the one attempt counted on version 2: %+v", charged)
	}
	// noFurtherCharge: a shortage of nodes adds nothing to the one attempt
	// the loss counted, and never holds version 2.
	noFurtherCharge := func(moment string) {
		t.Helper()
		block := h.findBlock(h.revFixed.Name)
		if block != nil && (block.AttemptsStarted != 1 || block.State == workloadtypes.RetryBlockBackoff || block.State == workloadtypes.RetryBlockHeld) {
			t.Fatalf("%s: version 2 was charged for a shortage of nodes: %+v", moment, block)
		}
	}
	// podState reads one pod as the apiserver holds it now; a pod of
	// another UID under the same name is the fresh one, so the first is
	// gone.
	podState := func(p *corev1.Pod) (deleting, gone bool) {
		t.Helper()
		pod := &corev1.Pod{}
		err := h.c.Get(h.ctx, client.ObjectKeyFromObject(p), pod)
		if apierrors.IsNotFound(err) || (err == nil && pod.UID != p.UID) {
			return true, true
		}
		if err != nil {
			t.Fatalf("get %s: %v", p.Name, err)
		}
		return pod.DeletionTimestamp != nil, false
	}
	// ended reports one more InstanceFailed than before; graceKept is what
	// holds until the grace has passed: nothing Failed, nothing charged.
	ended := func() bool { return len(h.failedWarnings) > warnings }
	graceKept := func(since metav1.Time) func() {
		return func() {
			t.Helper()
			leaderStands()
			noFurtherCharge("inside the grace")
			if waited := h.clk.Now().Sub(since.Time); waited <= h.unschedulableGrace {
				for _, row := range h.irStatuses() {
					if row.Phase == workloadtypes.InstancePhaseFailed {
						t.Fatalf("Instance %d read Failed %s into a placement grace of %s", row.Index, waited, h.unschedulableGrace)
					}
				}
			}
		}
	}
	// endedOnce: exactly one InstanceFailed, naming the scheduler's message.
	endedOnce := func() {
		t.Helper()
		if len(h.failedWarnings) != warnings+1 || !strings.Contains(h.failedWarnings[warnings], noRoom) {
			t.Fatalf("want exactly one more InstanceFailed naming the scheduler's message, got %v", h.failedWarnings[warnings:])
		}
		warnings++
	}
	// kept is what holds while the ended attempt's member is retired and
	// the next one built: the leader stands, nothing is charged, and no
	// InstanceFailed is raised again.
	kept := func() {
		t.Helper()
		leaderStands()
		noFurtherCharge("after the ending")
		if len(h.failedWarnings) != warnings {
			t.Fatalf("InstanceFailed was raised again for the same ended attempt: %v", h.failedWarnings[warnings:])
		}
	}
	retireAndRebuild := func(refusedMember *corev1.Pod) *corev1.Pod {
		t.Helper()
		deleting := func() bool { d, _ := podState(refusedMember); return d }
		if !h.runWithInvariant(3, deleting, kept) {
			h.dumpState("after the ending")
			t.Fatalf("the refused member was not marked for deletion within three passes of the ending: the ended attempt's pod is kept and waited on")
		}
		gone := func() bool { _, g := podState(refusedMember); return g }
		if !h.runWithInvariant(3, gone, kept) {
			h.dumpState("retiring the member")
			t.Fatalf("the retired member outlived the grace a retired replacement is given, %s", h.retiredReplacementGrace)
		}
		rebuilt := func() bool {
			pod := member()
			return pod != nil && pod.UID != refusedMember.UID
		}
		if !h.runWithInvariant(8, rebuilt, kept) {
			h.dumpState("fresh attempt")
			t.Fatalf("no fresh member was built after the refused one was retired")
		}
		noFurtherCharge("at the fresh attempt")
		return member()
	}

	if !h.runWithInvariant(12, ended, graceKept(refusedSince)) {
		h.dumpState("past the grace")
		t.Fatalf("the attempt was never ended after the placement grace")
	}
	endedOnce()
	second := retireAndRebuild(first)

	// The fresh attempt is refused in turn, waits out its own grace with
	// nothing Failed, and is ended once by it, as the first was.
	refusedAgain := func() bool {
		pod := member()
		if pod == nil || pod.UID != second.UID {
			return false
		}
		_, _, ok := workloadtypes.PodUnschedulable(pod)
		return ok
	}
	if !h.runWithInvariant(6, refusedAgain, kept) {
		h.dumpState("fresh member with no room")
		t.Fatalf("the fresh member was never refused placement")
	}
	_, secondSince, _ := workloadtypes.PodUnschedulable(member())
	if !h.runWithInvariant(12, ended, graceKept(secondSince)) {
		h.dumpState("past the second grace")
		t.Fatalf("the fresh attempt was never ended by its own grace: the ending ran once and the member built after it is not an attempt the grace can end")
	}
	endedOnce()
	third := retireAndRebuild(second)
	if third == nil {
		t.Fatalf("no member after the second retirement")
	}

	h.podGrace = 0
	h.releasePlacement()
	if !h.run(60, func() bool { return h.converged(h.revFixed.Name) }) {
		h.dumpState("after the room came back")
		t.Fatalf("the roll did not finish on version 2 once the member could be placed")
	}
	leaderStands()
	if len(h.heldWarnings) != 0 {
		t.Fatalf("version 2 was held for a shortage of nodes: %v", h.heldWarnings)
	}
}

// One Instance of one pod serves version 1 under SurgeThenDrain with
// maxSurge 1 and maxUnavailable 0, and the cluster has no room for one more
// pod. The operator pushes version 2. OME builds the replacement at the
// other ordinal, the scheduler refuses it, and the source keeps serving.
// Inside the placement grace nothing reads Failed. Once the grace has
// passed OME ends the attempt once: one InstanceFailed naming the
// scheduler's message, version 2 charged nothing. The refused pod is marked
// for deletion within the grace a retired replacement is given and is gone,
// and one fresh replacement is built as the next attempt, which is refused
// in turn and is not ended before its own grace has passed. Once the room
// is back the roll finishes on version 2.
//
// Cells: instance/Update/Surge/pod.unschedulable[target]/before, instance/Failed/pod.unschedulable[target]/before, instance/Failed/pod.deleted[target]/before
func TestUnplaceableSurgePod_PastTheGraceTheReplacementIsRetiredAndRebuiltOnce(t *testing.T) {
	const noRoom = "0/10 nodes are available: no node has room for one more pod."
	h := newRecoveryHarness(t, false)
	h.atomicStatus = true
	h.recorder = record.NewFakeRecorder(256)
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.unschedulableGrace = 2 * time.Minute
	h.retiredReplacementGrace = 10 * time.Second
	h.podGrace = 10 * time.Minute
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, 1) }) {
		h.dumpState("initial create")
		t.Fatalf("the Instance never settled on version 1")
	}

	// sourceServes is the promise the surge makes while the room is gone:
	// the version 1 pod stays in rotation, alone.
	sourceServes := func() {
		t.Helper()
		serving := h.servingPods()
		if len(serving) != 1 || serving[0].Spec.Containers[0].Image != goodImage {
			h.dumpState("serving set")
			t.Fatalf("%d pod(s) serving while the room is gone, want the one version 1 pod", len(serving))
		}
	}
	// replacement is the live version 2 pod of the Instance, nil while none
	// exists.
	replacement := func() *corev1.Pod {
		for _, pod := range h.podsOf(0) {
			if pod.Spec.Containers[0].Image == fixedImage {
				return pod
			}
		}
		return nil
	}
	tokenHeld := func() bool {
		row := h.instance(0)
		return row != nil && row.Operation != nil && row.Operation.Waiting == workloadtypes.WaitingReasonUnschedulable
	}
	// podState reads one pod as the apiserver holds it now; a pod of
	// another UID under the same name is the fresh one, so the first is
	// gone.
	podState := func(p *corev1.Pod) (deleting, gone bool) {
		t.Helper()
		pod := &corev1.Pod{}
		err := h.c.Get(h.ctx, client.ObjectKeyFromObject(p), pod)
		if apierrors.IsNotFound(err) || (err == nil && pod.UID != p.UID) {
			return true, true
		}
		if err != nil {
			t.Fatalf("get %s: %v", p.Name, err)
		}
		return pod.DeletionTimestamp != nil, false
	}
	noCharge := func(moment string) {
		t.Helper()
		block := h.findBlock(h.revFixed.Name)
		if block != nil && (block.AttemptsStarted != 0 || block.State == workloadtypes.RetryBlockBackoff || block.State == workloadtypes.RetryBlockHeld) {
			t.Fatalf("%s: version 2 was charged for a shortage of nodes: %+v", moment, block)
		}
	}

	h.holdPlacement(noRoom)
	h.setTarget(h.revFixed, fixedImage)
	refused := func() bool {
		pod := replacement()
		if pod == nil {
			return false
		}
		_, _, ok := workloadtypes.PodUnschedulable(pod)
		return ok && tokenHeld()
	}
	if !h.runWithInvariant(12, refused, sourceServes) {
		h.dumpState("push with no room")
		t.Fatalf("the replacement was never refused placement with the wait recorded on its row")
	}
	first := replacement()
	_, refusedSince, _ := workloadtypes.PodUnschedulable(first)

	warnings := len(h.failedWarnings)
	ended := func() bool { return len(h.failedWarnings) > warnings }
	graceKept := func(since metav1.Time) func() {
		return func() {
			t.Helper()
			sourceServes()
			noCharge("inside the grace")
			if waited := h.clk.Now().Sub(since.Time); waited <= h.unschedulableGrace {
				if row := h.instance(0); row.Phase == workloadtypes.InstancePhaseFailed {
					t.Fatalf("the Instance read Failed %s into a placement grace of %s", waited, h.unschedulableGrace)
				}
			}
		}
	}
	if !h.runWithInvariant(12, ended, graceKept(refusedSince)) {
		h.dumpState("past the grace")
		t.Fatalf("the attempt was never ended after the placement grace")
	}
	if len(h.failedWarnings) != warnings+1 || !strings.Contains(h.failedWarnings[warnings], noRoom) {
		t.Fatalf("want exactly one InstanceFailed naming the scheduler's message, got %v", h.failedWarnings[warnings:])
	}
	warnings++
	noCharge("at the ending")

	// kept is what holds while the ended attempt's pod is retired and the
	// next one built: the source serves, nothing is charged, and the same
	// ended attempt raises no second InstanceFailed.
	kept := func() {
		t.Helper()
		sourceServes()
		noCharge("after the ending")
		if len(h.failedWarnings) != warnings {
			t.Fatalf("InstanceFailed was raised again for the same ended attempt: %v", h.failedWarnings[warnings:])
		}
	}
	// paced is runWithInvariant that also reads what each pass asked for:
	// between the ending and the next attempt no pass may ask to run again
	// at once or faster than the gate cadence, since one that did would
	// turn the wait for the retired pod into passes with no pause. It counts
	// the passes it took and how many of them wrote the status.
	irVersion := func() string {
		t.Helper()
		ir := &v1beta1.InferenceReplica{}
		if err := h.c.Get(h.ctx, h.irKey(), ir); err != nil {
			t.Fatalf("get the InferenceReplica: %v", err)
		}
		return ir.ResourceVersion
	}
	passes, writes := 0, 0
	paced := func(max int, pred func() bool, inv func()) bool {
		t.Helper()
		for i := 0; i < max; i++ {
			inv()
			if pred() {
				return true
			}
			before := irVersion()
			res, err := h.stepResult()
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			passes++
			if res.Requeue || (res.RequeueAfter > 0 && res.RequeueAfter < h.requeue.Gate) {
				t.Fatalf("pass %d after the ending asked to run again at once (%+v) instead of on a cadence: passes with no pause", passes, res)
			}
			if irVersion() != before {
				writes++
			}
		}
		inv()
		return pred()
	}
	deleting := func() bool { d, _ := podState(first); return d }
	if !paced(3, deleting, kept) {
		h.dumpState("after the ending")
		t.Fatalf("the refused replacement was not marked for deletion within three passes of the ending: the ended attempt's pod is kept and ended again")
	}
	gone := func() bool { _, g := podState(first); return g }
	if !paced(3, gone, kept) {
		h.dumpState("retiring the replacement")
		t.Fatalf("the retired replacement outlived the grace a retired replacement is given, %s", h.retiredReplacementGrace)
	}
	rebuilt := func() bool {
		pod := replacement()
		return pod != nil && pod.UID != first.UID
	}
	if !paced(8, rebuilt, kept) {
		h.dumpState("fresh attempt")
		t.Fatalf("no fresh replacement was built after the refused one was retired")
	}
	if passes > 4 {
		t.Fatalf("%d passes from the ending to the fresh attempt, want at most 4: the wait for the retired pod ran as passes with no pause", passes)
	}
	t.Logf("from the ending to the fresh attempt: %d pass(es), %d of them wrote the status, every pass asked to run again on the cadence", passes, writes)
	second := replacement()
	refusedAgain := func() bool {
		pod := replacement()
		if pod == nil || pod.UID != second.UID {
			return false
		}
		_, _, ok := workloadtypes.PodUnschedulable(pod)
		return ok
	}
	if !h.runWithInvariant(6, refusedAgain, kept) {
		h.dumpState("fresh replacement with no room")
		t.Fatalf("the fresh replacement was never refused placement")
	}
	_, secondSince, _ := workloadtypes.PodUnschedulable(replacement())
	// The fresh attempt is one attempt: nothing ends it before its own
	// grace, and its grace ends it once.
	if !h.runWithInvariant(12, ended, graceKept(secondSince)) {
		h.dumpState("past the second grace")
		t.Fatalf("the fresh attempt was never ended by its own grace")
	}
	if len(h.failedWarnings) != warnings+1 {
		t.Fatalf("want exactly one InstanceFailed for the fresh attempt, got %v", h.failedWarnings[warnings:])
	}
	warnings++
	if !h.runWithInvariant(3, func() bool { d, _ := podState(second); return d }, kept) {
		h.dumpState("after the second ending")
		t.Fatalf("the fresh attempt's refused replacement was not marked for deletion after its ending")
	}
	if !h.runWithInvariant(3, func() bool { _, g := podState(second); return g }, kept) {
		h.dumpState("retiring the second replacement")
		t.Fatalf("the second retired replacement outlived the grace a retired replacement is given, %s", h.retiredReplacementGrace)
	}

	h.podGrace = 0
	h.releasePlacement()
	if !h.run(60, func() bool { return h.settledOn(h.revFixed, 1) }) {
		h.dumpState("after the room came back")
		t.Fatalf("the roll did not finish on version 2 once the pod could be placed")
	}
	if len(h.heldWarnings) != 0 {
		t.Fatalf("version 2 was held for a shortage of nodes: %v", h.heldWarnings)
	}
}

// gangFleetRoll is one pass of a push to version 2 over a replica of gangs
// of one leader and seven workers, every gang Ready on version 1 with its
// eight pods serving, under SurgeThenDrain at maxSurge 10 percent: the
// pass opens a gang surge on a tenth of the gangs. The pods are read from
// a snapshot built with them, the fake client holds version 1's revision,
// the status writes are no-ops, and the surge index each source claims is
// read off its row, which the pass reserves in the snapshot.
type gangFleetRoll struct {
	deps     workloadtypes.Deps
	input    workloadtypes.ReconcileInput
	plan     workloadtypes.ComponentPlan
	target   *appsv1.ControllerRevision
	snapshot *workload.ObservedSnapshot
	decision workload.Decision
}

func newGangFleetRoll(ctx context.Context, t *testing.T, instances int) gangFleetRoll {
	t.Helper()
	const running, pushed = "svc-engine-rev-a", "svc-engine-rev-b"
	const pods = 8
	input := fleetInput(instances, instances, pods, running)
	tenPercent := intstr.FromString("10%")
	input.DesiredSpec.Lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &tenPercent},
	}
	input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, input.DesiredSpec, input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: pushed, Namespace: "ns"}}
	snapshot := workload.SnapshotWithPodsForTest(input, fleetPods(instances, pods))
	decision, err := workload.Plan(ctx, input, plan, target, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithObjects(revisionWithPodSpec(t, running, "ns", input.DesiredSpec.PodSpec)).Build()
	return gangFleetRoll{
		deps:     workloadtypes.Deps{Client: c},
		input:    input,
		plan:     plan,
		target:   target,
		snapshot: snapshot,
		decision: decision,
	}
}

// execute runs the decided pass: the update pass that opens the surges,
// and the create pass that follows it.
func (r gangFleetRoll) execute(ctx context.Context) error {
	_, err := workload.Execute(ctx, r.deps, r.input, r.plan, r.target, r.snapshot, r.decision)
	return err
}

// surgesOpened is the surge index each source claimed in the pass, by
// source index.
func (r gangFleetRoll) surgesOpened() map[int32]int32 {
	opened := map[int32]int32{}
	for i := range r.input.ObservedState.InstanceStatuses {
		row := &r.input.ObservedState.InstanceStatuses[i]
		if row.Operation != nil && row.Operation.SurgeIndex != nil {
			opened[row.Index] = *row.Operation.SurgeIndex
		}
	}
	return opened
}

// TestUpdatePass_SurgesOfAFleetPassTakeTheNextFreeIndexesInOrder: the 400
// gang surges one pass opens over 4,000 gangs take the 400 indexes above
// the fleet, the lowest source first: source 0 surges at 4,000, source 1
// at 4,001, source 399 at 4,399, and no other source starts. The index is
// in the replacement gang's pod names, so the sequence is part of what an
// operator sees.
func TestUpdatePass_SurgesOfAFleetPassTakeTheNextFreeIndexesInOrder(t *testing.T) {
	const instances = 4000
	ctx := logr.NewContext(context.Background(), logr.Discard())
	roll := newGangFleetRoll(ctx, t, instances)
	if err := roll.execute(ctx); err != nil {
		t.Fatal(err)
	}
	opened := roll.surgesOpened()
	if len(opened) != instances/10 {
		t.Fatalf("surges opened: got %d want %d", len(opened), instances/10)
	}
	for source := int32(0); source < instances/10; source++ {
		if got, ok := opened[source]; !ok || got != instances+source {
			t.Errorf("source %d: surge index %d (claimed %v), want %d", source, got, ok, instances+source)
		}
	}
}

var updateGangSurgePass = flag.Bool("update-gang-surge-pass", false, "re-record testdata/gang_surge_pass_allocations.json from this run")

// All replacements share the set of taken indexes, so bytes grow with the gang
// count. The budgets at each size also catch extra work repeated for every gang.
func TestUpdatePassOpeningSurgesCostGrowsWithTheInstanceCount(t *testing.T) {
	if testing.Short() {
		t.Skip("fleet-size gate; skipped under -short")
	}
	const small, large = 500, 4000
	const ceiling = 10.0
	ctx := logr.NewContext(context.Background(), logr.Discard())
	sizes := []int{small, large}
	cost := map[int]allocationReading{}
	for _, n := range sizes {
		cost[n] = gangFleetPassCost(t, ctx, n)
	}
	ratio := float64(cost[large].bytes) / float64(cost[small].bytes)
	t.Logf("update pass opening %d surges: %d bytes at %d gangs, %d at %d, %.2fx (ceiling %.0fx)", large/10, cost[small].bytes, small, cost[large].bytes, large, ratio, ceiling)
	if ratio > ceiling {
		t.Fatalf("the pass over %d gangs allocates %.2fx the bytes of the pass over %d, above the ceiling of %.0fx: the cost grows faster than the count", large, ratio, small, ceiling)
	}
	t.Run("cost per size", func(t *testing.T) {
		golden := allocbudget.Open(t, "testdata/gang_surge_pass_allocations.json", *updateGangSurgePass)
		defer golden.Close()
		for _, n := range sizes {
			name := fmt.Sprintf("%d gangs/", n)
			t.Logf("Opening replacements for %d gangs used %d bytes and %d allocations", n, cost[n].bytes, cost[n].allocs)
			golden.CheckCount(name+"bytes", int64(cost[n].bytes))
			golden.CheckCount(name+"allocations", int64(cost[n].allocs))
		}
	})
}

// Each pass reserves the replacements it opens. A fresh roll for each sample
// lets us measure the same work and exclude the cost of building the fleet.
func gangFleetPassCost(t *testing.T, ctx context.Context, n int) allocationReading {
	t.Helper()
	var best allocationReading
	for i := 0; i < allocbudget.Samples; i++ {
		roll := newGangFleetRoll(ctx, t, n)
		reading, err := measureCall(func() error { return roll.execute(ctx) })
		if err != nil {
			t.Fatal(err)
		}
		if opened := len(roll.surgesOpened()); opened != n/10 {
			t.Fatalf("%d gangs: the pass opened %d surges, want %d", n, opened, n/10)
		}
		if i == 0 || reading.bytes < best.bytes {
			best.bytes = reading.bytes
		}
		if i == 0 || reading.allocs < best.allocs {
			best.allocs = reading.allocs
		}
	}
	return best
}

// TestReconcile_FailedInstanceOnItsRevisionWithARefusedSet_RollRebuildsItUnderItsOwnBudgetSlot:
// two single-pod Instances serve version 1 under RecreatePod with an
// unavailability budget of one. The operator pushes version 2 while the
// cluster has no room: Instance 0's pod is drained and deleted and the pod
// rebuilt for version 2 is refused by the scheduler. The operator then
// pushes version 1 back, so the recreate reopens at version 1 and the pod
// it rebuilds is refused as well. Once the placement grace has passed the
// attempt is ended: the row reads Failed with no operation on the revision
// it targets, with its refused pod still live. That is not a resting
// state. The next pass opens a fresh recreate at the same revision under
// the budget slot the Instance's own outage already holds, deletes the
// refused pod and rebuilds it, while Instance 1 keeps serving untouched;
// once the cluster has room again Instance 0 serves version 1. The same
// holds for a gang under InPlaceIfPossible, which every in-place strategy
// rebuilds as a recreate: an in-place patch never unbinds a pod, so a
// refused set of a promoted row comes only from a rebuild.
//
// Cells: instance/Failed/pod.unschedulable[source]/before
func TestReconcile_FailedInstanceOnItsRevisionWithARefusedSet_RollRebuildsItUnderItsOwnBudgetSlot(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gang     bool
		strategy workloadtypes.UpdateStrategyType
	}{
		{name: "single pod under RecreatePod", strategy: workloadtypes.UpdateStrategyRecreatePod},
		{name: "gang under InPlaceIfPossible", gang: true, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failedInstanceOnItsRevisionWithARefusedSetIsRebuilt(t, tc.gang, tc.strategy)
		})
	}
}

func failedInstanceOnItsRevisionWithARefusedSetIsRebuilt(t *testing.T, gang bool, strategy workloadtypes.UpdateStrategyType) {
	t.Helper()
	const noRoom = "0/4 nodes are available: 4 node(s) had untolerated taint(s)."
	const replicas = 2
	h := offTargetCrashHarness(t, gang, strategy, 0, 1, workloadtypes.RestartPolicyNone, replicas)
	h.unschedulableGrace = 2 * time.Minute

	// refusedPodOn is Instance 0's live pod on rev that the scheduler refused.
	refusedPodOn := func(rev *appsv1.ControllerRevision) *corev1.Pod {
		for _, pod := range h.podsOf(0) {
			if pod.Labels[query.LabelRevisionHash] != query.RevisionOf(rev).Hash() {
				continue
			}
			if _, _, refused := workloadtypes.PodUnschedulable(pod); refused {
				return pod
			}
		}
		return nil
	}
	// otherUntouched is the promise every step keeps: Instance 1 serves
	// version 1 and the roll stays within its budget.
	otherUntouched := func() {
		t.Helper()
		rollStaysWithinBudget(t, h, strategy, 0, 1)
		if !h.untouchedOn(1, h.revV1) || !h.instanceServes(1) {
			h.dumpState("other Instance")
			t.Fatalf("Instance 1 was taken while Instance 0 serves nothing: the Instance that is down is the one the budget allows down")
		}
	}

	h.holdPlacement(noRoom)
	h.setTarget(h.revFixed, fixedImage)
	if !h.runWithInvariant(40, func() bool { return refusedPodOn(h.revFixed) != nil }, otherUntouched) {
		h.dumpState("push with no room")
		t.Fatalf("the pod rebuilt for version 2 was never refused placement")
	}
	h.setTarget(h.revV1, goodImage)
	if !h.runWithInvariant(40, func() bool { return refusedPodOn(h.revV1) != nil }, otherUntouched) {
		h.dumpState("push back with no room")
		t.Fatalf("the pod rebuilt for version 1 was never refused placement")
	}

	endedOnItsRevision := func() bool {
		row := h.instance(0)
		return row != nil && row.Phase == workloadtypes.InstancePhaseFailed && row.Operation == nil &&
			row.RunningRevision == h.revV1.Name && refusedPodOn(h.revV1) != nil
	}
	if !h.runWithInvariant(80, endedOnItsRevision, otherUntouched) {
		h.dumpState("grace")
		t.Fatalf("the placement grace never ended the attempt on the revision the row already runs")
	}
	refused := refusedPodOn(h.revV1).UID
	reopened := func() bool {
		row := h.instance(0)
		return row != nil && row.Phase == workloadtypes.InstancePhaseUpdating && row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate
	}
	if !h.runWithInvariant(3, reopened, otherUntouched) {
		h.dumpState("resting Failed")
		t.Fatalf("a Failed row with no operation and a live refused pod rested instead of re-opening its recreate; last hold %+v", h.lastHold())
	}
	if hold := h.lastHold(); hold != nil && hold.Gate == workloadtypes.RolloutHoldGateBudget && strings.Contains(hold.Reason, "Instance 0 on revision") {
		t.Fatalf("the start was held by the slot its own outage holds: %+v", hold)
	}

	h.releasePlacement()
	if !h.runWithInvariant(120, func() bool { return h.settledOn(h.revV1, replicas) }, otherUntouched) {
		h.dumpState("room back")
		t.Fatalf("Instance 0 never served version 1 again once the cluster had room; last hold %+v", h.lastHold())
	}
	for _, pod := range h.livePods() {
		if pod.UID == refused {
			t.Fatalf("the refused pod %s is still in the API; the recreate did not replace it", pod.Name)
		}
	}
}

// Starting updates within the rollout budget.

// TestReconcile_UpdateGateNil_AllowsAll asserts the dispatcher treats
// a nil UpdateGate as always-allowed — workload-side unit tests and
// the IR adapter (which doesn't wire coordination gates) rely on this.
// One Instance serves an earlier revision and the plan rolls it to the
// target, so the start is the gate's to allow: the pass records the
// Instance's update and ends without error.
func TestReconcile_UpdateGateNil_AllowsAll(t *testing.T) {
	in := minimalInput(t)
	in.UpdateGate = nil
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev"},
	}
	rolled := false
	in.MutateInstance = func(_ context.Context, _ int32, mutate func(*types.InstanceStatus) bool) error {
		s := in.ObservedState.InstanceStatuses[0]
		if mutate(&s) && s.Operation != nil && s.Operation.Type == types.InstanceOperationUpdate {
			rolled = true
		}
		return nil
	}
	pod := testfixture.PodForInstance(in.OwnerObject.(*v1beta1.InferenceService), 0, true, true)
	pod.Labels[query.LabelRevisionHash] = "priorrev"
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(pod).Build()
	deps := types.Deps{Client: c, Expectations: types.NewExpectations()}
	target := desiredRevisionForTest(t, c, in)
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod}

	if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !rolled {
		t.Fatal("a nil gate must let the roll start; no update was recorded on the Instance")
	}
}

// TestReconcile_UpdateRan_RequeuesAndSkipsCreate pins the
// bump-during-bump dispatch rule: when ANY Update.call fires in the per-
// Instance loop (even one returning done=true), the dispatcher MUST
// return Requeue WITHOUT running the Create pass. The Create pass
// reads ObservedState (a snapshot) which is stale wrt the mutations
// the Update calls just committed; running Create on stale state
// corrupts RunningRevision (Create promotes pods to target.Name even
// when the pods are on a different revision) and creates duplicate
// pods (Create's scale-up reads the pre-promote ActiveOrdinal and
// thinks the canonical slot is missing).
//
// We exercise the path by seeding an Instance with Phase=Updating —
// DetectUpdateTrigger returns true on this phase, so Update fires —
// and asserting the dispatcher returns Requeue. The minimal stub
// MutateInstance keeps the test focused on the dispatcher contract
// (not on per-op behavior); the surge/recreate state machines have
// their own per-op tests.
func TestReconcile_UpdateRan_RequeuesAndSkipsCreate(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		// Phase=Updating triggers DetectUpdateTrigger → true regardless
		// of RunningRevision; the dispatcher MUST call Update.
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev"},
	}
	plan := minimalPlan()
	plan.UpdateStrategy = types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain}
	// Provide a non-nil target so the Update loop is even considered.
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		// Update can error if its per-op machine refuses (e.g., InPlaceOnly
		// + ineligible diff). For this dispatch-shape test we only care
		// about the Requeue contract; ignore op-level errors and only
		// assert when the dispatcher returns nil-error.
		t.Logf("Reconcile op error (expected for dispatch-shape test): %v", err)
	}
	// The load-bearing assertion: dispatcher returned Requeue=true (or
	// RequeueAfter > 0) — Create did NOT run. A dispatcher that fell
	// through to Create would return Create's result (possibly
	// Requeue=false).
	if !result.Requeue && result.RequeueAfter == 0 {
		t.Errorf("dispatcher must Requeue when any Update fired; got %+v", result)
	}
}

// TestReconcile_ScaleUpDuringUpdate_CreatesFreshIndices pins scale-out
// during a rollout: with instance-0 mid-update (Phase=
// Updating) and the plan asking for indices [0,1,2], the dispatcher must
// materialize the brand-new (surge-free) indices 1 and 2 THIS reconcile
// — not starve them behind the in-flight rollout on index 0 — then
// requeue. Index 0's status must remain Updating: the full Create-pass
// promote does not run on it (CreateFreshIndices skips non-surge-free
// indices, and the gated full Create pass at the bottom is bypassed).
func TestReconcile_ScaleUpDuringUpdate_CreatesFreshIndices(t *testing.T) {
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	// Index 0's InstanceStatus on IR.
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "llama-70b-engine"},
		Status: v1beta1.InferenceReplicaStatus{
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{
				Index:           0,
				Incarnation:     1,
				Phase:           v1beta1.OMENativeInstanceUpdating,
				RunningRevision: "llama-70b-engine-priorrev",
			}},
		},
	}
	// Index 0's existing in-flight pod, so the Update pass operates on a
	// real pod and the fresh-pass create can't accidentally collide.
	pod0 := enginePod(isvc.Name, isvc.Namespace, 0)
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc, ir, pod0).Build()
	// The test owns its expectations store: the process-wide default is
	// shared with every other test in the package, and a create another
	// test expected for the same owner would hold this one's fresh
	// indices back.
	deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

	in := minimalInput(t)
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev"},
	}
	in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
	// Plan asks for 3 single-pod instances. Index 0 is mid-update; 1,2 brand-new.
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  3,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 2, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain},
	}
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Dispatcher must requeue (index 0 still updating) — it must NOT
	// return Create's steady-state zero result.
	if !result.Requeue && result.RequeueAfter == 0 {
		t.Errorf("dispatcher must requeue while index 0 updates; got %+v", result)
	}

	// Load-bearing: the brand-new indices were materialized THIS reconcile.
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	got := map[string]bool{}
	for _, p := range pods.Items {
		got[p.Name] = true
	}
	if !got["llama-70b-engine-1-default-0"] {
		t.Errorf("fresh index 1 must be created during the in-flight rollout; got %v", got)
	}
	if !got["llama-70b-engine-2-default-0"] {
		t.Errorf("fresh index 2 must be created during the in-flight rollout; got %v", got)
	}

	// Index 0's status must still be Updating — the full Create promote
	// did not run on it.
	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
		t.Fatalf("get isvc: %v", err)
	}
	s0 := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, 0)
	if s0 == nil || s0.Phase != v1beta1.OMENativeInstanceUpdating {
		t.Errorf("index 0 must remain Phase=Updating (Create promote must not run on it); got %+v", s0)
	}
}

// TestHeldByPartition pins the partition count predicate: a hold
// candidate is held iff its rank in the candidate order is below a
// positive partition (PartitionHeldIndices owns candidate membership).
// A nil partition or partition<=0 holds nothing.
func TestHeldByPartition(t *testing.T) {
	part := func(n int32) *int32 { return &n }
	cases := []struct {
		name      string
		partition *int32
		rank      int32
		held      bool
	}{
		{"nil Partition", nil, 0, false},
		{"Partition=0 holds nothing", part(0), 0, false},
		{"Partition=2 holds rank 0", part(2), 0, true},
		{"Partition=2 holds rank 1", part(2), 1, true},
		{"Partition=2 rolls rank 2", part(2), 2, false},
		{"Partition=2 rolls rank 3", part(2), 3, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := query.HeldByPartition(tc.partition, tc.rank); got != tc.held {
				t.Errorf("HeldByPartition(rank=%d) = %v, want %v", tc.rank, got, tc.held)
			}
		})
	}
}

// TestEffectivePartition pins the source precedence of the partition
// hold: the projected pacing partition wins whenever it is set — an
// explicit 0 releases every Instance even over a user partition — and
// only a nil pacing partition defers to the user's RollingUpdate.
func TestEffectivePartition(t *testing.T) {
	part := func(n int32) *int32 { return &n }
	cases := []struct {
		name   string
		pacing *types.WorkloadPacing
		ru     *types.RollingUpdate
		want   *int32
	}{
		{"neither set", nil, nil, nil},
		{"user partition only", nil, &types.RollingUpdate{Partition: part(2)}, part(2)},
		{"pacing partition only", &types.WorkloadPacing{Partition: part(3)}, nil, part(3)},
		{"pacing wins over user", &types.WorkloadPacing{Partition: part(3)}, &types.RollingUpdate{Partition: part(2)}, part(3)},
		{"pacing 0 releases over user", &types.WorkloadPacing{Partition: part(0)}, &types.RollingUpdate{Partition: part(2)}, part(0)},
		{"pacing block without partition defers", &types.WorkloadPacing{}, &types.RollingUpdate{Partition: part(2)}, part(2)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := workloadops.EffectivePartition(tc.pacing, tc.ru)
			switch {
			case got == nil && tc.want == nil:
			case got == nil || tc.want == nil || *got != *tc.want:
				t.Errorf("EffectivePartition = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestReconcile_NoBudget_NoGate pins the raw uncapped dispatcher
// contract: with UpdateGate nil and a nil per-Component RollingUpdate
// (both PerComponentMax{Surge,Unavailable}Budget resolve to
// BudgetNoLimit), NOTHING throttles how many Instances start a fresh
// update in ONE pass. Seed 8 Ready Instances all on a prior revision and
// the dispatcher starts a fresh surge on ALL 8 in a single reconcile.
//
// This is the raw dispatch shape. In a cluster the per-Component
// RollingUpdate is inherited from the ServingRuntime or the configured
// cluster default, so PerComponentMax*Budget != -1 and the loop's
// projected-vs-budget check caps fresh starts per pass. With neither
// (nil RollingUpdate here) the dispatcher is uncapped by design — the
// group-level UpdateGate is the only other layer, and it is nil too. The
// test asserts that uncapped contract so a change that silently re-caps
// (or fails to dispatch) the raw path is caught.
func TestReconcile_NoBudget_NoGate(t *testing.T) {
	const replicas = int32(8)

	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	// No UpdateGate: the cross-Component coordination layer is out of the
	// loop, matching the IR adapter and webhook-bypassed shape.
	in.UpdateGate = nil
	in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)

	// 8 Ready Instances, all on a prior revision → DetectUpdateTrigger's
	// cheap RunningRevision != target.Name fast-path fires for every one,
	// and startingFresh is true (Phase != Updating).
	observed := make([]types.InstanceStatus, 0, replicas)
	instances := make([]types.InstancePlan, 0, replicas)
	for i := int32(0); i < replicas; i++ {
		observed = append(observed, types.InstanceStatus{
			Index: i, Incarnation: 1, Phase: types.InstancePhaseReady,
			RunningRevision: "llama-70b-engine-priorrev",
		})
		instances = append(instances, types.InstancePlan{
			Index: i, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}},
		})
	}
	in.ObservedState.InstanceStatuses = observed

	// SurgeThenDrain + nil RollingUpdate → BudgetNoLimit on both layers.
	plan := types.ComponentPlan{
		Component:      types.ComponentEngine,
		Replicas:       replicas,
		Instances:      instances,
		UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain},
	}
	// Sanity-check the premise: both per-Component budgets are uncapped.
	if got := escalation.PerComponentMaxSurgeBudget(plan.UpdateStrategy.RollingUpdate, replicas); got != escalation.BudgetNoLimit {
		t.Fatalf("premise: MaxSurge budget must be BudgetNoLimit for nil RollingUpdate, got %d", got)
	}
	if got := escalation.PerComponentMaxUnavailableBudget(plan.UpdateStrategy.RollingUpdate, replicas); got != escalation.BudgetNoLimit {
		t.Fatalf("premise: MaxUnavailable budget must be BudgetNoLimit for nil RollingUpdate, got %d", got)
	}

	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}

	result, err := workload.Reconcile(context.Background(), deps, in, plan, target)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	// Every Instance surged this pass → all done=false → requeue.
	if result.RequeueAfter == 0 {
		t.Errorf("uncapped fleet dispatch leaves all instances updating; expected requeue, got %+v", result)
	}

	// Load-bearing: count Instances that started a fresh op in ONE pass.
	// Each fresh surge stamps Phase=Updating + Operation.Step=Surge. With
	// no budget and no gate, all 8 start in this single pass.
	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), fresh); err != nil {
		t.Fatalf("get isvc: %v", err)
	}
	started := int32(0)
	for i := int32(0); i < replicas; i++ {
		s := instanceStatusByIndex(c, fresh, v1beta1.EngineComponent, i)
		if s != nil && s.Phase == v1beta1.OMENativeInstanceUpdating {
			started++
		}
	}
	if started != replicas {
		t.Errorf("uncapped dispatcher must start a fresh update on all %d instances in ONE pass; got %d", replicas, started)
	}
}

// TestReconcile_InPlaceMetadataUpdateProgressesWithinMaxUnavailable verifies
// that a metadata-only rollout holds its MaxUnavailable slot until a fresh
// observation promotes the current Instance, then advances to the next index.
// The runtime may report a different repository alias for the unchanged image.
func TestReconcile_InPlaceMetadataUpdateProgressesWithinMaxUnavailable(t *testing.T) {
	scheme := makeScheme(t)
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
	runningName := "llama-70b-engine-oldhash"
	targetName := "llama-70b-engine-newhash"
	runningRaw, err := json.Marshal(revision.DataPayload{
		PodSpec: spec,
		PodMeta: &metav1.ObjectMeta{Annotations: map[string]string{"release": "one"}},
	})
	if err != nil {
		t.Fatalf("marshal running revision: %v", err)
	}
	targetRaw, err := json.Marshal(revision.DataPayload{
		PodSpec: spec,
		PodMeta: &metav1.ObjectMeta{Annotations: map[string]string{"release": "two"}},
	})
	if err != nil {
		t.Fatalf("marshal target revision: %v", err)
	}
	running := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: runningName, Namespace: "prod"}}
	running.Data.Raw = runningRaw
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: targetName, Namespace: "prod"}}
	target.Data.Raw = targetRaw

	labelsFor := func(index string) map[string]string {
		return map[string]string{
			constants.InferenceServicePodLabelKey: "llama-70b",
			constants.OMEComponentLabel:           string(types.ComponentEngine),
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelInstanceIdx:                index,
			query.LabelInstanceIncarnation:        "1",
			query.LabelRunner:                     "default",
			query.LabelPodOrdinal:                 "0",
			query.LabelRevisionHash:               "oldhash",
		}
	}
	// A steady-state serving pod: kubelet has folded the satisfied serving
	// gate into PodReady, which is what the shared promote bar reads.
	readyConditions := []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
	podFor := func(index string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "llama-70b-engine-" + index + "-default-0",
				Namespace:   "prod",
				Labels:      labelsFor(index),
				Annotations: map[string]string{"release": "one"},
			},
			Spec: *spec.DeepCopy(),
			Status: corev1.PodStatus{
				Conditions:        append([]corev1.PodCondition(nil), readyConditions...),
				ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Image: "mirror.example.com/test:v1"}},
			},
		}
	}
	pod0 := podFor("0")
	pod1 := podFor("1")
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine", Namespace: "prod"},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: runningName},
			{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: runningName},
		}},
	}
	live := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithObjects(running, target, ir, pod0, pod1).
		Build()
	cached := &staleInPlacePodClient{
		Client: live,
		stale:  true,
		pods:   []*corev1.Pod{pod0.DeepCopy(), pod1.DeepCopy()},
	}
	deps := types.Deps{Client: cached, APIReader: live}
	markNotReady := false
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		InstanceReadyTimeout: 30 * time.Minute,
		UpdateStrategy: types.UpdateStrategy{
			Type: types.UpdateStrategyInPlaceIfPossible,
			InPlaceUpdateStrategy: &types.InPlaceUpdateStrategy{
				MarkNotReadyDuringLifecycle: &markNotReady,
			},
			RollingUpdate: &types.RollingUpdate{MaxUnavailable: intOrStringInt(1)},
		},
	}

	inputWithStatuses := func(statuses []types.InstanceStatus) types.ReconcileInput {
		input := minimalInput(t)
		input.DesiredSpec.Replicas = 2
		input.DesiredSpec.PodSpec = spec
		input.ObservedState.InstanceStatuses = append([]types.InstanceStatus(nil), statuses...)
		isvc := input.OwnerObject.(*v1beta1.InferenceService)
		input.MutateInstance = roundTripMutateInstance(live, isvc, types.ComponentEngine)
		return input
	}
	staleStatuses := make([]types.InstanceStatus, 0, len(ir.Status.InstanceStatuses))
	for _, status := range ir.Status.InstanceStatuses {
		staleStatuses = append(staleStatuses, v1beta1convert.InstanceStatusToWorkload(status))
	}
	staleInput := func() types.ReconcileInput {
		return inputWithStatuses(staleStatuses)
	}
	inputFromAPI := func() types.ReconcileInput {
		current := &v1beta1.InferenceReplica{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(ir), current); err != nil {
			t.Fatalf("get InferenceReplica: %v", err)
		}
		statuses := make([]types.InstanceStatus, 0, len(current.Status.InstanceStatuses))
		for _, status := range current.Status.InstanceStatuses {
			statuses = append(statuses, v1beta1convert.InstanceStatusToWorkload(status))
		}
		return inputWithStatuses(statuses)
	}
	assertStatus := func(index int32, phase v1beta1.OMENativeInstancePhase, runningRevision string) {
		t.Helper()
		status := instanceStatusByIndex(live, inputFromAPI().OwnerObject.(*v1beta1.InferenceService), v1beta1.EngineComponent, index)
		if status == nil {
			t.Fatalf("instance %d status not found", index)
		}
		if status.Phase != phase || status.RunningRevision != runningRevision {
			t.Errorf("instance %d: phase=%q runningRevision=%q, want phase=%q runningRevision=%q",
				index, status.Phase, status.RunningRevision, phase, runningRevision)
		}
	}
	assertPodRevision := func(pod *corev1.Pod, annotation, hash string) {
		t.Helper()
		got := &corev1.Pod{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod %s: %v", pod.Name, err)
		}
		if got.Annotations["release"] != annotation || got.Labels[query.LabelRevisionHash] != hash {
			t.Errorf("pod %s: release=%q hash=%q, want release=%q hash=%q",
				pod.Name, got.Annotations["release"], got.Labels[query.LabelRevisionHash], annotation, hash)
		}
	}

	result, err := workload.Reconcile(context.Background(), deps, staleInput(), plan, target)
	if err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	if result.RequeueAfter != testRequeueIntervals.Operation {
		t.Errorf("first Reconcile requeue: got %v want %v", result.RequeueAfter, testRequeueIntervals.Operation)
	}
	assertStatus(0, v1beta1.OMENativeInstanceUpdating, runningName)
	assertStatus(1, v1beta1.OMENativeInstanceReady, runningName)
	assertPodRevision(pod0, "two", "newhash")
	assertPodRevision(pod1, "one", "oldhash")

	result, err = workload.Reconcile(context.Background(), deps, staleInput(), plan, target)
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if result.RequeueAfter <= 0 {
		t.Errorf("second Reconcile must retain a follow-up requeue, got %v", result.RequeueAfter)
	}
	assertStatus(0, v1beta1.OMENativeInstanceReady, targetName)
	assertStatus(1, v1beta1.OMENativeInstanceReady, runningName)
	assertPodRevision(pod1, "one", "oldhash")

	cached.stale = false
	if _, err := workload.Reconcile(context.Background(), deps, inputFromAPI(), plan, target); err != nil {
		t.Fatalf("third Reconcile: %v", err)
	}
	assertStatus(1, v1beta1.OMENativeInstanceUpdating, runningName)
	assertPodRevision(pod1, "two", "newhash")

	if _, err := workload.Reconcile(context.Background(), deps, inputFromAPI(), plan, target); err != nil {
		t.Fatalf("fourth Reconcile: %v", err)
	}
	assertStatus(1, v1beta1.OMENativeInstanceReady, targetName)
}

// TestReconcile_StrategyFlipMidSurge_RespectsUnavailabilityBudget pins the
// budget contract across a mid-rollout strategy change.
//
// The two per-Component budgets are accounted from InstanceOperation.Step,
// but the dispatcher chooses WHICH budget a fresh start is charged to from
// the live strategy. An Instance admitted under maxSurge and still carrying
// a surge step therefore contributes nothing to the unavailability count —
// even on the pass where the flipped strategy is about to drive it as an
// unavailable update. The dispatcher reads that as unused headroom and
// admits a fresh start on top.
//
// The invariant asserted here is mode-agnostic and holds under any fix: at
// the end of one pass, no more Instances may be driven as unavailable-mode
// updates than maxUnavailable allows, and no more as surge-mode updates
// than maxSurge allows. It does not presume whether the in-flight Instance
// keeps surging or is handed to the new mode — only that whichever happens,
// it is counted.
//
// The Instances here carry no recorded running-revision baseline, so
// InPlaceIfPossible resolves to recreate exactly as it does in production
// against an unrecorded baseline. Both flipped arms therefore drive the
// recreate drain; both are unavailable modes, which is the property the
// budget is denominated in. The genuine image-patch path is covered by the
// per-Instance tests in workload/ops.
func TestReconcile_StrategyFlipMidSurge_RespectsUnavailabilityBudget(t *testing.T) {
	const (
		maxSurge       = 1
		maxUnavailable = 1
	)
	for _, tc := range []struct {
		name     string
		strategy types.UpdateStrategyType
	}{
		{"SurgeThenDrain retained", types.UpdateStrategySurgeThenDrain},
		{"flipped to InPlaceIfPossible", types.UpdateStrategyInPlaceIfPossible},
		{"flipped to RecreatePod", types.UpdateStrategyRecreatePod},
		// InPlaceOnly is deliberately absent. These Instances carry no recorded
		// running-revision baseline, so InPlaceOnly cannot prove the diff is
		// image-only and the mode chooser errors out before the pass reaches any
		// budget decision — the row would assert nothing. Its dispatch is covered
		// by the per-Instance tests in workload/ops, which do seed a baseline.
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			deps := types.Deps{Client: c}

			in := minimalInput(t)
			in.DesiredSpec.Replicas = 4
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				// Index 0 was admitted under maxSurge on a prior wake-up and
				// still carries its surge step.
				{
					Index: 0, Incarnation: 1,
					Phase: types.InstancePhaseUpdating, RunningRevision: "prior-rev",
					Operation: &types.InstanceOperation{
						Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget",
					},
				},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
				{Index: 3, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "prior-rev"},
			}
			// Record the mode each Instance was actually driven as, at the
			// moment its Update operation is stamped. Reading Operation after
			// the pass would miss it: with no pods in the fake client the ops
			// escalate and clear the operation before the pass returns.
			drivenAs := map[int32]string{}
			in.MutateInstance = func(_ context.Context, idx int32, fn func(*types.InstanceStatus) bool) error {
				for i := range in.ObservedState.InstanceStatuses {
					if in.ObservedState.InstanceStatuses[i].Index != idx {
						continue
					}
					s := &in.ObservedState.InstanceStatuses[i]
					_ = fn(s)
					if _, seen := drivenAs[idx]; !seen &&
						s.Operation != nil && s.Operation.Type == types.InstanceOperationUpdate {
						drivenAs[idx] = s.Operation.Step
					}
					break
				}
				return nil
			}

			instances := make([]types.InstancePlan, 4)
			for i := range instances {
				instances[i] = types.InstancePlan{
					Index: int32(i), Incarnation: 1,
					Runners: []types.RunnerPlan{{Name: "default", Size: 1}},
				}
			}
			plan := types.ComponentPlan{
				Component: types.ComponentEngine,
				Replicas:  4,
				Instances: instances,
				UpdateStrategy: types.UpdateStrategy{
					Type: tc.strategy,
					RollingUpdate: &types.RollingUpdate{
						MaxSurge:       intOrStringInt(maxSurge),
						MaxUnavailable: intOrStringInt(maxUnavailable),
					},
				},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
				// Per-op state machines can error against an empty fake client
				// (no live pods to drain). The contract under test is the
				// budget accounting, not the per-op outcome.
				t.Logf("Reconcile op error (expected against empty fake client): %v", err)
			}

			var unavailable, surging []int32
			for idx, step := range drivenAs {
				if unavailableModeStep(step) {
					unavailable = append(unavailable, idx)
					continue
				}
				surging = append(surging, idx)
			}
			slices.Sort(unavailable)
			slices.Sort(surging)

			if len(unavailable) > maxUnavailable {
				t.Errorf("%d Instances driven as unavailable-mode updates (indices %v, steps %v) against maxUnavailable=%d",
					len(unavailable), unavailable, drivenAs, maxUnavailable)
			}
			if len(surging) > maxSurge {
				t.Errorf("%d Instances driven as surge-mode updates (indices %v, steps %v) against maxSurge=%d",
					len(surging), surging, drivenAs, maxSurge)
			}
		})
	}
}

// runnerPod is enginePod for one Runner of instance idx, so a gang
// (leader + worker) can be seeded pod by pod.
func runnerPod(isvc, ns string, idx int32, runner string) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, runner, 0)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.Labels[query.LabelRunner] = runner
	return pod
}

// TestReconcile_GangInPlaceFallbackIsGatedAsRecreate pins the mechanism
// the update pass reports to the coordination gate. The gate waives its
// capacity checks for an in-place start because the patch returns the
// same pod; a gang under an in-place strategy never patches, it
// recreates, so its start must reach the gate as RecreatePod and be
// held whenever the gate would hold a recreate. A single-pod in-place
// start keeps its declared strategy. The gate here models the waiver:
// it admits an in-place mechanism and holds every other one on Ratio.
func TestReconcile_GangInPlaceFallbackIsGatedAsRecreate(t *testing.T) {
	gang := []types.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	single := []types.RunnerPlan{{Name: "default", Size: 1}}
	cases := []struct {
		name        string
		strategy    types.UpdateStrategyType
		runners     []types.RunnerPlan
		wantConsult types.UpdateStrategyType
		wantHeld    bool
	}{
		{"gang InPlaceIfPossible is consulted as a recreate and held", types.UpdateStrategyInPlaceIfPossible, gang, types.UpdateStrategyRecreatePod, true},
		{"gang InPlaceOnly is consulted as a recreate and held", types.UpdateStrategyInPlaceOnly, gang, types.UpdateStrategyRecreatePod, true},
		{"gang RecreatePod is held", types.UpdateStrategyRecreatePod, gang, types.UpdateStrategyRecreatePod, true},
		{"single-pod InPlaceIfPossible keeps the waiver", types.UpdateStrategyInPlaceIfPossible, single, types.UpdateStrategyInPlaceIfPossible, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
			}
			in := minimalInput(t)
			// The running revision differs from the target by an image only,
			// so a single-pod start is genuinely an in-place patch.
			running := in.DesiredSpec.PodSpec.DeepCopy()
			running.Containers[0].Image = "test:v0"
			objs := []client.Object{isvc, revisionWithPodSpec(t, "llama-70b-engine-priorrev", isvc.Namespace, running)}
			for _, r := range tc.runners {
				objs = append(objs, runnerPod(isvc.Name, isvc.Namespace, 0, r.Name))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
				WithObjects(objs...).Build()
			deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

			in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
			podCount := int32(len(tc.runners))
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: "llama-70b-engine-priorrev", PodCount: podCount, ServingPodCount: podCount,
			}}
			var consulted []types.UpdateStrategyType
			in.UpdateGate = func(_ int32, _ string, strategy types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				consulted = append(consulted, strategy)
				if strategy == types.UpdateStrategyInPlaceIfPossible || strategy == types.UpdateStrategyInPlaceOnly {
					return true, "", ""
				}
				return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
			}
			var hold *types.RolloutHold
			in.RecordRolloutHold = func(h *types.RolloutHold) { hold = h }

			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: tc.runners}},
				UpdateStrategy: types.UpdateStrategy{Type: tc.strategy},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			_, err := workload.Reconcile(context.Background(), deps, in, plan, target)
			if want := []types.UpdateStrategyType{tc.wantConsult}; !slices.Equal(consulted, want) {
				t.Errorf("gate consulted with %v, want %v", consulted, want)
			}
			if !tc.wantHeld {
				// The admitted start runs its op against the fake client; the
				// op's outcome belongs to the op's own tests.
				if err != nil {
					t.Logf("op error after an admitted start: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if hold == nil || hold.Gate != types.RolloutHoldGateRatio {
				t.Errorf("RolloutHold = %+v, want the gate's Ratio hold", hold)
			}
			// A held start touches nothing: every pod of the Instance is still
			// there and none is terminating.
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != len(tc.runners) {
				t.Errorf("held start left %d pods, want %d", len(pods.Items), len(tc.runners))
			}
			for i := range pods.Items {
				if pods.Items[i].DeletionTimestamp != nil {
					t.Errorf("held start is draining %s", pods.Items[i].Name)
				}
			}
			if s := instanceStatusByIndex(c, isvc, v1beta1.EngineComponent, 0); s != nil && s.Phase != v1beta1.OMENativeInstanceReady {
				t.Errorf("held start moved the row to %s, want Ready", s.Phase)
			}
		})
	}
}

// TestReconcile_SinglePodInPlaceDiffIsGatedAsRecreate pins the mechanism a
// single-pod InPlaceIfPossible start reports to the coordination gate. The
// gate waives its capacity checks for an in-place start because the patch
// returns the same pod; a diff beyond regular-container images, or a
// running revision that is gone, resolves the start to a recreate, which
// drains the pod before anything returns, so it must reach the gate as
// RecreatePod and be held whenever the gate would hold a recreate. An
// image-only diff keeps the waiver. The gate here models the waiver: it
// admits an in-place mechanism and holds every other one on Ratio.
func TestReconcile_SinglePodInPlaceDiffIsGatedAsRecreate(t *testing.T) {
	const runningName = "llama-70b-engine-priorrev"
	cases := []struct {
		name        string
		running     func(target *corev1.PodSpec) *corev1.PodSpec // nil: the revision is gone
		wantConsult types.UpdateStrategyType
		wantHeld    bool
	}{
		{"image-only diff keeps the waiver", func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Image = "test:v0"
			return running
		}, types.UpdateStrategyInPlaceIfPossible, false},
		{"diff beyond images is consulted as a recreate and held", func(target *corev1.PodSpec) *corev1.PodSpec {
			running := target.DeepCopy()
			running.Containers[0].Env = []corev1.EnvVar{{Name: "MODE", Value: "batch"}}
			return running
		}, types.UpdateStrategyRecreatePod, true},
		{"gone running revision is consulted as a recreate and held", nil, types.UpdateStrategyRecreatePod, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scheme := makeScheme(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
			}
			in := minimalInput(t)
			objs := []client.Object{isvc, enginePod(isvc.Name, isvc.Namespace, 0)}
			if tc.running != nil {
				objs = append(objs, revisionWithPodSpec(t, runningName, isvc.Namespace, tc.running(in.DesiredSpec.PodSpec)))
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
				WithObjects(objs...).Build()
			deps := types.Deps{Client: c, Expectations: types.NewExpectations()}

			in.MutateInstance = roundTripMutateInstance(c, isvc, types.ComponentEngine)
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{{
				Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady,
				RunningRevision: runningName, PodCount: 1, ServingPodCount: 1,
			}}
			var consulted []types.UpdateStrategyType
			in.UpdateGate = func(_ int32, _ string, strategy types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				consulted = append(consulted, strategy)
				if strategy == types.UpdateStrategyInPlaceIfPossible || strategy == types.UpdateStrategyInPlaceOnly {
					return true, "", ""
				}
				return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
			}
			var hold *types.RolloutHold
			in.RecordRolloutHold = func(h *types.RolloutHold) { hold = h }

			plan := types.ComponentPlan{
				Component:      types.ComponentEngine,
				Replicas:       1,
				Instances:      []types.InstancePlan{{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}}},
				UpdateStrategy: types.UpdateStrategy{Type: types.UpdateStrategyInPlaceIfPossible},
			}
			target := &appsv1.ControllerRevision{
				ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
			}

			_, err := workload.Reconcile(context.Background(), deps, in, plan, target)
			if want := []types.UpdateStrategyType{tc.wantConsult}; !slices.Equal(consulted, want) {
				t.Errorf("gate consulted with %v, want %v", consulted, want)
			}
			if !tc.wantHeld {
				// The admitted start runs its op against the fake client; the
				// op's outcome belongs to the op's own tests.
				if err != nil {
					t.Logf("op error after an admitted start: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if hold == nil || hold.Gate != types.RolloutHoldGateRatio {
				t.Errorf("RolloutHold = %+v, want the gate's Ratio hold", hold)
			}
			// A held start touches nothing: the pod is still there, not
			// terminating, and the row is still Ready.
			pods := &corev1.PodList{}
			if err := c.List(context.Background(), pods, client.InNamespace("prod")); err != nil {
				t.Fatalf("list pods: %v", err)
			}
			if len(pods.Items) != 1 {
				t.Errorf("held start left %d pods, want 1", len(pods.Items))
			}
			for i := range pods.Items {
				if pods.Items[i].DeletionTimestamp != nil {
					t.Errorf("held start is draining %s", pods.Items[i].Name)
				}
			}
			if s := instanceStatusByIndex(c, isvc, v1beta1.EngineComponent, 0); s != nil && s.Phase != v1beta1.OMENativeInstanceReady {
				t.Errorf("held start moved the row to %s, want Ready", s.Phase)
			}
		})
	}
}

// inPlaceOnlyHarness converges replicas single-pod Instances on v1 under
// InPlaceOnly with the given unavailability budget and restart policy,
// with the runner container named as the renderer names it so container
// restart evidence is read.
func inPlaceOnlyHarness(t *testing.T, replicas int32, maxUnavailable intstr.IntOrString, policy types.RestartPolicy) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(64)
	h.replicas = replicas
	maxSurge := intstr.FromInt32(0)
	h.lifecycle = types.Lifecycle{
		RestartPolicy: &policy,
		UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceOnly,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	return h
}

// podUIDByInstance maps every planned Instance to the UID of its one pod.
func (h *recoveryHarness) podUIDByInstance(replicas int32) map[int32]ktypes.UID {
	h.t.Helper()
	uids := make(map[int32]ktypes.UID, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		pods := h.podsOf(idx)
		if len(pods) != 1 {
			h.t.Fatalf("instance %d has %d live pods, want 1", idx, len(pods))
		}
		uids[idx] = pods[0].UID
	}
	return uids
}

// TestReconcile_InPlaceOnly_ImagePushRollsEveryInstance: four single-pod
// Instances serve v1 under InPlaceOnly when an image push lands. Each pod
// is patched where it runs: the kubelet kills the old container, the new
// image comes up under the same pod UID, and the Instance is promoted on
// the new revision once it is Ready again. The budget admits the next
// Instance as soon as the promoted one is back in rotation, so the roll
// walks every Instance one at a time, never surges, never recreates a pod
// and never opens a repair; it ends with every Instance Ready on the new
// revision. Under maxUnavailable 1 and 25 percent, both restart policies,
// and whether the node reports the new image under its own name or under
// the old one, as a node that holds one image under two tags does.
//
// Cells: instance/Update/InPlace/pod.containersReady[source]/boundary@T-inplace-ready
func TestReconcile_InPlaceOnly_ImagePushRollsEveryInstance(t *testing.T) {
	const replicas = 4
	budgets := []struct {
		name           string
		maxUnavailable intstr.IntOrString
	}{
		{"maxUnavailable-1", intstr.FromInt32(1)},
		{"maxUnavailable-25pct", intstr.FromString("25%")},
	}
	nodes := []struct {
		name            string
		imageNameOnNode map[string]string
	}{
		{"distinct-images", nil},
		{"second-tag-of-one-image", map[string]string{fixedImage: goodImage}},
	}
	for _, budget := range budgets {
		for _, policy := range []types.RestartPolicy{types.RestartPolicyNone, types.RestartPolicyRecreateInstance} {
			for _, node := range nodes {
				t.Run(fmt.Sprintf("%s/%s/%s", budget.name, policy, node.name), func(t *testing.T) {
					h := inPlaceOnlyHarness(t, replicas, budget.maxUnavailable, policy)
					h.imageNameOnNode = node.imageNameOnNode
					uids := h.podUIDByInstance(replicas)
					allowed := escalation.PerComponentMaxUnavailableBudget(h.lifecycle.UpdateStrategy.RollingUpdate, replicas)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)

					oneAtATimeInPlace := func() {
						if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > allowed {
							h.dumpState("budget")
							t.Fatalf("%d Instances offline for the roll, budget %d", n, allowed)
						}
						offline := int32(0)
						for idx := int32(0); idx < replicas; idx++ {
							if !h.instanceServes(idx) {
								offline++
							}
							pods := h.podsOf(idx)
							if len(pods) != 1 || pods[0].UID != uids[idx] {
								h.dumpState("pod identity")
								t.Fatalf("instance %d no longer runs the pod it had before the push: an in-place roll patches, it does not recreate", idx)
							}
						}
						if offline > allowed {
							h.dumpState("floor")
							t.Fatalf("%d Instances out of rotation, want at most %d", offline, allowed)
						}
						if h.repairInFlight() {
							h.dumpState("repair")
							t.Fatalf("a repair opened on an Instance the roll was patching")
						}
					}
					if !h.runWithInvariant(160, func() bool { return h.settledOn(h.revFixed, replicas) }, oneAtATimeInPlace) {
						h.dumpState("after the push")
						t.Fatalf("the roll stopped: %d of %d Instances Ready on the new revision", len(h.landedOn(h.revFixed)), replicas)
					}
					for idx := int32(0); idx < replicas; idx++ {
						h.requirePodsRender(idx, h.revFixed, fixedImage)
					}
					if h.sawEvent(types.EventReasonRestartTriggered) {
						t.Fatalf("a restart was recorded during an in-place roll: %v", h.events)
					}
				})
			}
		}
	}
}

// livePodProbesNeverReady reports whether any live pod still carries the
// never-ready probe.
func (h *recoveryHarness) livePodProbesNeverReady() bool {
	for _, pod := range h.livePods() {
		if probesNeverReadyPath(pod) {
			return true
		}
	}
	return false
}

// inPlaceIfPossibleHarness is replicas single-pod Instances settled on v1
// under InPlaceIfPossible with maxSurge 0 and the given maxUnavailable.
// gated lists the Component in a rollout group with a run open.
func inPlaceIfPossibleHarness(t *testing.T, replicas, maxUnavailable int32, gated bool) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, false, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = replicas
	maxSurge := intstr.FromInt32(0)
	unavail := intstr.FromInt32(maxUnavailable)
	h.lifecycle = types.Lifecycle{
		UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceIfPossible,
			RollingUpdate: &types.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &unavail},
		},
	}
	if gated {
		consults := 0
		h.gate = rollingGroupGate(h, replicas, 0, maxUnavailable, &consults)
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	return h
}

// requireRollWithinUnavailableBudget fails the test when more than budget
// Instances are offline for the roll, fewer than replicas-budget serve, or
// a repair has opened on an Instance the roll owns.
func requireRollWithinUnavailableBudget(t *testing.T, h *recoveryHarness, replicas, budget int32) {
	t.Helper()
	if n := escalation.CurrentUnavailableInFlight(h.irStatuses()); n > budget {
		h.dumpState("budget")
		t.Fatalf("%d Instances offline for the roll, budget %d", n, budget)
	}
	if n := h.servingInstances(); n < replicas-budget {
		h.dumpState("floor")
		t.Fatalf("%d Instances in rotation, floor %d", n, replicas-budget)
	}
	if h.repairInFlight() {
		h.dumpState("repair")
		t.Fatalf("a repair opened on an Instance the roll owns")
	}
}

// TestRollback_HeldInPlacePushOnNeverReadyRevisionLandsTheStartingRevision:
// four single-pod Instances serve v1 under InPlaceIfPossible with
// maxUnavailable 1. A push whose diff reaches past the container images
// (a readiness probe) rolls as a recreate, and the pod it rebuilds runs
// without ever turning Ready, so the roll parks at its budget: one
// Instance dark on the new revision, three serving v1. Re-applying v1
// then lands v1 on every Instance within that budget. The parked
// Instance's pod was rendered from the new revision, so no in-place patch
// brings it back: its attempt is rebuilt at v1, no pod of the new
// revision is left, the three serving Instances keep their pods and stay
// in rotation, and no repair opens. Standalone and listed in a rollout
// group with a run open.
//
// Cells: instance/Update/Drain/spec.revision/before, instance/Ready/spec.revision/before
func TestRollback_HeldInPlacePushOnNeverReadyRevisionLandsTheStartingRevision(t *testing.T) {
	const replicas = 4
	for _, shape := range rollShapes {
		t.Run(shape.name, func(t *testing.T) {
			h := inPlaceIfPossibleHarness(t, replicas, 1, shape.gated)
			uids := h.podUIDByInstance(replicas)

			// The new revision: v1's image behind a readiness probe its pod
			// never passes, a diff no image patch can apply or undo.
			stuckSpec := h.podSpec(goodImage)
			stuckSpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
			}}
			revStuck := h.ensureRevision(stuckSpec)
			stuckHash := query.RevisionOf(revStuck).Hash()
			h.setTarget(revStuck, goodImage)
			h.desired.PodSpec = stuckSpec

			withinBudget := func() { requireRollWithinUnavailableBudget(t, h, replicas, 1) }
			// Parked: the rebuilt Instance runs the new revision's pod with
			// no readiness, the other three are untouched on v1.
			parked := func() bool {
				s := h.instance(0)
				if s == nil || s.Phase != types.InstancePhaseUpdating || s.Operation == nil || s.Operation.TargetRevision != revStuck.Name {
					return false
				}
				pods := h.podsOf(0)
				if len(pods) != 1 || pods[0].Labels[query.LabelRevisionHash] != stuckHash || !probesNeverReadyPath(pods[0]) || podreadiness.IsContainersReady(pods[0]) {
					return false
				}
				for idx := int32(1); idx < replicas; idx++ {
					if !h.untouchedOn(idx, h.revV1) || !h.instanceServes(idx) {
						return false
					}
				}
				return true
			}
			if !h.runWithInvariant(20, parked, withinBudget) {
				h.dumpState("push")
				t.Fatalf("the push never parked at its budget with one Instance dark on %s", revStuck.Name)
			}
			for i := 0; i < 3; i++ {
				h.step()
				withinBudget()
			}
			if !parked() {
				h.dumpState("held")
				t.Fatalf("the parked roll moved while its only rebuilt pod never turned Ready")
			}

			// The rollback: v1 re-applied over the parked roll.
			h.setTarget(h.revV1, goodImage)
			floorHeld := func() {
				withinBudget()
				for idx := int32(1); idx < replicas; idx++ {
					if !h.untouchedOn(idx, h.revV1) {
						h.dumpState("rollback")
						t.Fatalf("instance %d left v1 during a rollback onto v1", idx)
					}
					if pods := h.podsOf(idx); len(pods) != 1 || pods[0].UID != uids[idx] {
						h.dumpState("rollback")
						t.Fatalf("instance %d no longer runs the pod it served v1 with: the rollback rebuilt an Instance that never left v1", idx)
					}
				}
			}
			if !h.runWithInvariant(40, func() bool { return h.settledOn(h.revV1, replicas) }, floorHeld) {
				h.dumpState("after the rollback")
				t.Fatalf("the rollback did not settle on %s: %d of %d Instances Ready on it, a pod of the rolled-back revision alive: %v",
					h.revV1.Name, len(h.landedOn(h.revV1)), replicas, h.livePodProbesNeverReady())
			}
			if h.livePodProbesNeverReady() {
				h.dumpState("leftover")
				t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
			}
			h.requirePodsRender(0, h.revV1, goodImage)
		})
	}
}

// TestRollback_AtTheLastInstanceOfAnInPlaceRollComesBackInPlace: four
// single-pod Instances listed in a rollout group roll an image push in
// place under InPlaceIfPossible with maxUnavailable 1. With three
// Instances Ready on the new revision and the last at most mid-patch, v1
// is re-applied. Every Instance comes back to v1 in place: the same pod
// UIDs throughout, at most one Instance out of rotation at a time, no
// repair, and no pod of the new revision left.
//
// Cells: instance/Update/InPlace/spec.revision/before, instance/Ready/spec.revision/boundary@T-ready-inplace
func TestRollback_AtTheLastInstanceOfAnInPlaceRollComesBackInPlace(t *testing.T) {
	const replicas = 4
	h := inPlaceIfPossibleHarness(t, replicas, 1, true)
	uids := h.podUIDByInstance(replicas)
	inPlaceWithinBudget := func() {
		requireRollWithinUnavailableBudget(t, h, replicas, 1)
		for idx := int32(0); idx < replicas; idx++ {
			if pods := h.podsOf(idx); len(pods) != 1 || pods[0].UID != uids[idx] {
				h.dumpState("pod identity")
				t.Fatalf("instance %d no longer runs the pod it had before the push: an in-place roll patches, it does not recreate", idx)
			}
		}
	}

	h.setTarget(h.revFixed, fixedImage)
	atTheLast := func() bool { return len(h.landedOn(h.revFixed)) == replicas-1 }
	if !h.runWithInvariant(80, atTheLast, inPlaceWithinBudget) {
		h.dumpState("push")
		t.Fatalf("the roll never reached its last Instance: %d of %d Ready on %s", len(h.landedOn(h.revFixed)), replicas, h.revFixed.Name)
	}

	h.setTarget(h.revV1, goodImage)
	if !h.runWithInvariant(80, func() bool { return h.settledOn(h.revV1, replicas) }, inPlaceWithinBudget) {
		h.dumpState("after the rollback")
		t.Fatalf("the rollback did not settle on %s: %d of %d Instances Ready on it", h.revV1.Name, len(h.landedOn(h.revV1)), replicas)
	}
	if h.livePodOnImage(fixedImage) {
		t.Fatalf("a pod of the rolled-back revision is still alive after the rollback settled")
	}
	for idx := int32(0); idx < replicas; idx++ {
		h.requirePodsRender(idx, h.revV1, goodImage)
	}
}

// TestReconcile_AdmissionOutageOnASurgeHoldsAtTheCadence: a surge roll on
// Instances that keep serving while the apiserver cannot take their
// replacement creates to admission. The source pod stays in rotation for
// the whole outage, so the row is serving and waiting at once. The wait
// is announced once, the row is written once, and every refused pass asks
// for the configured operation cadence. A status write is a watch event
// that wakes the controller at once, so a pass that rewrote the row would
// run the controller, and its events, at apiserver speed for as long as
// the outage lasted. When admission answers again the create lands, the
// token goes, and the roll completes.
func TestReconcile_AdmissionOutageOnASurgeHoldsAtTheCadence(t *testing.T) {
	const replicas = 2
	h := newRecoveryHarness(t, false)
	h.recorder = record.NewFakeRecorder(256)
	h.replicas = replicas
	h.useRollingBudget(types.UpdateStrategySurgeThenDrain)
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	h.events = nil

	h.admissionDown = true
	h.setTarget(h.revFixed, fixedImage)
	const refusedPasses = 6
	for i := 1; i <= refusedPasses; i++ {
		if i == 2 {
			// The first refused pass records the wait; from here on the
			// row's report is settled and nothing may rewrite it.
			h.statusWrites = 0
		}
		res, err := h.stepResult()
		if err != nil {
			t.Fatalf("refused pass %d: %v (an admission outage is a wait, not an error)", i, err)
		}
		if res.Requeue || res.RequeueAfter != testRequeueIntervals.Operation {
			t.Fatalf("refused pass %d: got %+v want RequeueAfter=%v, the configured operation cadence", i, res, testRequeueIntervals.Operation)
		}
	}
	if got := h.eventCount(types.EventReasonInstanceAdmissionUnavailable); got != 1 {
		t.Errorf("%s events over %d refused passes: got %d want 1, once per hold (%v)",
			types.EventReasonInstanceAdmissionUnavailable, refusedPasses, got, h.events)
	}
	if h.statusWrites != 0 {
		t.Errorf("status writes after the wait was recorded: got %d want 0; each is a watch event that wakes the controller at once", h.statusWrites)
	}
	held := 0
	for _, s := range h.irStatuses() {
		if s.Operation == nil || s.Operation.Waiting != types.RejectionReasonAdmissionUnavailable {
			continue
		}
		held++
		if s.LastFailure == nil || !strings.Contains(s.LastFailure.Message, "failed calling webhook") {
			t.Errorf("instance %d: LastFailure %+v, want the apiserver's words naming the webhook", s.Index, s.LastFailure)
		}
	}
	if held != 1 {
		t.Errorf("rows holding the admission wait: got %d want 1, the one surge maxSurge=1 admits", held)
	}
	if got := h.instancesServingOn(goodImage); got != replicas {
		t.Errorf("instances serving on the source image under the outage: got %d want %d", got, replicas)
	}

	h.admissionDown = false
	if !h.run(60, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		h.dumpState("after admission returned")
		t.Fatalf("the roll never completed once admission answered again")
	}
	for _, s := range h.irStatuses() {
		if s.Operation != nil {
			t.Errorf("instance %d: operation %+v left open after the roll", s.Index, s.Operation)
		}
	}
}

// surgePods lists the pods at the surge ordinal of any Instance on the
// target revision: the replacements the pass has opened.
func (f *terminatingSurgeFixture) surgePods() []string {
	f.t.Helper()
	list := &corev1.PodList{}
	if err := f.c.List(context.Background(), list, client.InNamespace("prod")); err != nil {
		f.t.Fatalf("list pods: %v", err)
	}
	var names []string
	for i := range list.Items {
		if list.Items[i].Labels[query.LabelRevisionHash] == "newtarget" {
			names = append(names, list.Items[i].Name)
		}
	}
	slices.Sort(names)
	return names
}

// wreckedPushRows are the rows a corrected push finds after a strategy
// edit from RecreatePod to SurgeThenDrain landed while Instance 0 was
// rebuilding at a crashing revision: Instance 0 Failed with its rebuilt
// pod alive and serving nothing, and Instance 1 Failed with its source
// still serving beside the replacement the surge admitted after the edit
// left behind. Both attempts were disposed, so neither row carries an
// operation and nothing is Terminating.
func wreckedPushRows(now time.Time) []types.InstanceStatus {
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	return []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 1, ServingPodCount: 0, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
	}
}

// TestReconcile_CorrectedPushKeepsTheCeilingOverALiveExtraPod pins the
// surge ceiling over a replacement left alive: the Component already
// carries replicas plus maxSurge pods, so the dark Instance's start,
// first in line because it restores capacity, is denied while the extra
// pod holds the slot, and the Instance holding it starts instead by
// evicting it. The first pass creates nothing; the pass after the
// eviction opens exactly that Instance's surge, and the dark Instance
// still waits.
//
// Cells: instance/Failed/spec.revision/before, instance/Failed/gate.deny[Budget]/before
func TestReconcile_CorrectedPushKeepsTheCeilingOverALiveExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rebuilt := liveEnginePod("llama-70b", "prod", 0, 0, "crashrev", now)
	wreckage := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	f := newTerminatingSurgeFixture(t, wreckedPushRows(now), []int32{0, 1}, []int32{1}, rebuilt, wreckage)

	f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the extra pod: %v", got)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(wreckage), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the extra pod must be evicted by a start on its own Instance, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("the Instance holding the extra pod must start the surge that replaces it, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("the dark Instance's start must wait for the slot, got %+v", row)
	}

	// The informer observes the eviction, so the surge may create into
	// the freed name.
	f.deps.ExpectationsCache().ObservedDelete("prod", "llama-70b", types.ComponentEngine, 1)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); !slices.Equal(got, []string{"llama-70b-engine-1-default-1"}) {
		t.Fatalf("the pass after the eviction must open exactly the holding Instance's surge, got %v", got)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("the dark Instance's start must wait while the surge it was denied for is in flight, got %+v", row)
	}
}

// TestReconcile_CorrectedPushUnderABudgetBelowTheKeptReplacements_StartsOneHolder
// locks the arithmetic behind a lowered budget: both Instances keep a
// replacement a failed attempt left standing, so two extra pods stand under a
// maxSurge of 1. A start on either Instance evicts its own extra pod first
// and adds no pod, so the other Instance's extra pod is no charge against
// it: the first pass starts Instance 0 by evicting its pod, and Instance 1
// waits behind that start, not behind a slot no start could free. The pass
// after the eviction opens Instance 0's surge alone, and the Component
// never lists more pods than stood when the push arrived.
//
// Cells: instance/Failed/spec.revision/before, instance/Failed/gate.deny[Budget]/before
func TestReconcile_CorrectedPushUnderABudgetBelowTheKeptReplacements_StartsOneHolder(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "DeadlineExceeded", Message: "Update/Surge exceeded InstanceReadyTimeout", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-crashrev",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
	}
	kept0 := liveEnginePod("llama-70b", "prod", 0, 1, "crashrev", now)
	kept1 := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, kept0, kept1)

	f.pass()

	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("Instance 0 must start by evicting the replacement it keeps, got %+v; hold %+v", row, f.holds)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(kept0), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the start on Instance 0 must evict its own kept replacement, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("Instance 1 must wait behind the one start the budget admits, got %+v", row)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(kept1), &corev1.Pod{}); err != nil {
		t.Fatalf("Instance 1's kept replacement must stand until its own start replaces it, got %v", err)
	}
	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("no surge pod may be created before the eviction is observed, got %v", got)
	}

	f.deps.ExpectationsCache().ObservedDelete("prod", "llama-70b", types.ComponentEngine, 0)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); !slices.Equal(got, []string{"llama-70b-engine-0-default-1"}) {
		t.Fatalf("the pass after the eviction must open Instance 0's surge alone, got %v", got)
	}
	if listed := f.listedPods(); len(listed) > 4 {
		t.Fatalf("the Component must never list more pods than stood when the push arrived (4), lists %v", listed)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseFailed || row.Operation != nil {
		t.Fatalf("Instance 1 must wait while Instance 0's surge is in flight, got %+v", row)
	}
}

// TestReconcile_SurgeHoldNamesTheLiveExtraPod pins the hold over a live
// extra pod: when no start is admitted, the Component reports the Budget
// hold naming the Terminating pod it waits on and the extra pod a start
// on its Instance will replace, and the pass asks to come back when the
// Terminating pod's grace elapses. Once it has, the Instance holding the
// extra pod starts, taking over the slot its own pod held.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_SurgeHoldNamesTheLiveExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 2, ServingPodCount: 1},
	}
	wreckage := liveEnginePod("llama-70b", "prod", 1, 1, "crashrev", now)
	retired := terminatingEnginePod("llama-70b", "prod", 5, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, wreckage, retired)

	res := f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened over the held slots: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name {
		t.Fatalf("the Component must report a Budget hold on %s, got %+v", f.target.Name, hold)
	}
	for _, want := range []string{retired.Name, wreckage.Name, "extra pod"} {
		if !strings.Contains(hold.Reason, want) {
			t.Fatalf("the hold must name %q, got %q", want, hold.Reason)
		}
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the Terminating pod's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}

	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("the start on the holding Instance evicts its extra pod before it creates anything, got %v", got)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(wreckage), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the extra pod must be evicted by a start on its own Instance, got %v", err)
	}
	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating {
		t.Fatalf("the Instance holding the extra pod must be the one that starts, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseReady {
		t.Fatalf("the other Instance must wait for the slot, got %+v", row)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a start is admitted, still %+v", hold)
	}
}

// TestReconcile_RebuildOfANeverPromotedInstanceIsNotHeldByAnotherInstancesExtraPod
// shows the budget's reading of a start that adds no pod. Instance 0's
// failed replacement stands beside its serving source and holds the one
// surge slot. Instance 1 never ran a revision: its only pod waits on the
// same image and serves nothing, so its start rebuilds that pod in place
// and takes no slot. The pass opens the rebuild instead of holding it on
// the slot the other Instance's pod holds, and Instance 0's own retry
// opens beside it.
//
// Cells: instance/Failed/gate.deny[Budget]/before
func TestReconcile_RebuildOfANeverPromotedInstanceIsNotHeldByAnotherInstancesExtraPod(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 1, ServingPodCount: 0, LastFailure: failure},
	}
	extra := liveEnginePod("llama-70b", "prod", 0, 1, "newtarget", now.Add(-2*time.Minute))
	own := liveEnginePod("llama-70b", "prod", 1, 0, "newtarget", now.Add(-2*time.Minute))
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0}, extra, own)

	f.pass()

	if row := f.in.ObservedState.Instance(1); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepDrain {
		t.Fatalf("the never-promoted Instance's rebuild must open: it adds no pod and takes nothing further offline, got %+v", row)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Phase != types.InstancePhaseUpdating || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("the Instance holding the extra pod must still open its own retry over it, got %+v", row)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold stands while both starts open, got %+v", hold)
	}
	if listed := f.listedPods(); len(listed) > 3 {
		t.Fatalf("the Component must never carry more than replicas plus maxSurge pods, lists %v", listed)
	}
}

// TestReconcile_TheHeldAnswerIsTheHoldBesideABudgetDenial is a prefill
// side whose roll the coordination gate holds under the Held gate (the
// decoder named to move first is Held) while an earlier start of the
// same pass is denied by the surge budget: Instance 1's pod left rotation
// a moment ago, so its start is listed first, and Instance 0's live
// failed replacement holds the one surge slot against it. The slot frees
// only through a start on Instance 0, which the gate holds, so the
// Component reports the Held answer: it is what every start of this side
// waits on until the operator acts, and the Budget wait has no way out of
// its own.
func TestReconcile_TheHeldAnswerIsTheHoldBesideABudgetDenial(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: metav1.NewTime(now.Add(-time.Minute))}
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", TargetRevision: "llama-70b-engine-newtarget",
			PodCount: 2, ServingPodCount: 1, LastFailure: failure},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 0},
	}
	extra := liveEnginePod("llama-70b", "prod", 0, 1, "newtarget", now.Add(-2*time.Minute))
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0}, extra, unreadyEnginePod(1, 10*time.Second))
	const heldReason = "engine batch 2 waits for decoder batch 2 to serve first (0 of 2 serving, 1 failed), and the decoder is held: " +
		"update to svc-decoder-target held after 3 failed attempt(s): the image cannot be pulled; " +
		"a corrected revision, or a release of the held revision on the decoder, resumes both sides"
	var consults int
	f.in.UpdateGate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults++
		return false, types.RolloutHoldGateHeld, heldReason
	}

	f.pass()

	if consults == 0 {
		t.Fatalf("no start of the pass reached the coordination gate")
	}
	if got := f.surgePods(); len(got) != 1 || got[0] != extra.Name {
		t.Fatalf("no start may open while the roll is held, pods on the target: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateHeld || hold.Reason != heldReason || hold.Target != f.target.Name {
		t.Fatalf("the Component must report the gate's Held answer on %s, got %+v", f.target.Name, hold)
	}
}

// correctedPushRows are the rows a corrected push finds after an attempt
// at a crashing revision was disposed on Instance 1: both Instances on
// the prior revision, Instance 1 Failed with no operation and its source
// still serving beside the replacement the attempt left behind.
func correctedPushRows(now time.Time) []types.InstanceStatus {
	return []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseFailed, RunningRevision: "llama-70b-engine-priorrev", PodCount: 2, ServingPodCount: 1,
			LastFailure: &types.InstanceTermination{Reason: "CrashLoopBackOff", Message: "replacement crashed after it served", Time: metav1.NewTime(now.Add(-time.Minute))}},
	}
}

// TestReconcile_CorrectedPushWaitsForATerminatingReplacement pins the
// surge ceiling over a draining pod: a replacement an attempt abandoned
// holds its surge slot while the API still lists it inside its deletion
// grace, so a corrected push opens no surge beside it. The Component
// reports the Budget hold naming that pod, and the pass asks to come
// back when the pod's grace elapses, since nothing in the cluster
// announces that instant.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Failed/gate.deny[Budget]/before, instance/Ready/pod.terminating[source]/before
func TestReconcile_CorrectedPushWaitsForATerminatingReplacement(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	res := f.pass()

	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the Terminating replacement: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name {
		t.Fatalf("the Component must report a Budget hold on %s, got %+v", f.target.Name, hold)
	}
	if !strings.Contains(hold.Reason, abandoned.Name) || !strings.Contains(hold.Reason, "Terminating pod") {
		t.Fatalf("the hold must name the Terminating replacement, got %q", hold.Reason)
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the replacement's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}
}

// TestReconcile_CorrectedPushOpensOnceTheReplacementIsGone pins the
// release: the first pass after the Terminating replacement leaves the
// API admits the surge the hold withheld, and the hold clears with it.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Failed/gate.deny[Budget]/before
func TestReconcile_CorrectedPushOpensOnceTheReplacementIsGone(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	f.pass()
	if hold := f.lastHold(); hold == nil {
		t.Fatalf("the first pass must hold while the replacement drains")
	}
	f.removePod(abandoned)
	f.clk.Step(time.Second)
	f.pass()

	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the replacement is gone, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_CorrectedPushOpensOnceTheGraceElapsedThoughThePodIsListed
// pins the bound on the wait: a replacement past its own deletion
// deadline, which the API stamped at the request time plus the pod's
// grace, stops counting even though its kubelet has not reaped it, so
// the surge opens and the hold clears without anything being
// force-deleted.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Failed/gate.deny[Budget]/before
func TestReconcile_CorrectedPushOpensOnceTheGraceElapsedThoughThePodIsListed(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	abandoned := terminatingEnginePod("llama-70b", "prod", 1, 1, "crashrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, correctedPushRows(now), []int32{0, 1}, []int32{0, 1}, abandoned)

	f.pass()
	if hold := f.lastHold(); hold == nil {
		t.Fatalf("the first pass must hold while the replacement drains")
	}
	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()

	stored := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(abandoned), stored); err != nil {
		t.Fatalf("the replacement must still be listed past its grace: %v", err)
	}
	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the grace elapsed, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_TerminatingPodOfAnUnownedIndexHoldsTheRollOnlyWithinItsGrace
// pins the bound for a pod the plan does not own, the shape a
// scale-down leaves while its last pod drains: it holds a surge slot
// while inside its grace and releases it when the grace elapses, whether
// or not the object is gone.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_TerminatingPodOfAnUnownedIndexHoldsTheRollOnlyWithinItsGrace(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
	}
	retired := terminatingEnginePod("llama-70b", "prod", 5, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{0, 1}, retired)

	res := f.pass()
	if got := f.surgePods(); len(got) != 0 {
		t.Fatalf("a surge opened beside the draining pod: %v", got)
	}
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || !strings.Contains(hold.Reason, retired.Name) {
		t.Fatalf("the hold must name the draining pod, got %+v", hold)
	}
	if res.RequeueAfter != terminatingSurgeGrace {
		t.Fatalf("the pass must come back when the pod's grace elapses (%s), asked for %+v", terminatingSurgeGrace, res)
	}

	f.clk.Step(terminatingSurgeGrace + time.Second)
	f.pass()
	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("exactly one surge must open once the grace elapsed, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("the hold must clear once a surge is admitted, still %+v", hold)
	}
}

// TestReconcile_TerminatingMigrationSourceDoesNotHoldTheRoll pins that a
// migration pair's pods are the pair's own: both of its indices are the
// plan's, so the source draining beside its promoted replacement is not
// an extra pod and an unrelated roll opens at once.
//
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_TerminatingMigrationSourceDoesNotHoldTheRoll(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	surgeIndex := int32(2)
	rows := []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseMigrating, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "move-1", SurgeIndex: &surgeIndex}},
		{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: "CreateSurge", RequestUUID: "move-1"}},
	}
	source := terminatingEnginePod("llama-70b", "prod", 1, 0, "priorrev", now.Add(terminatingSurgeGrace), terminatingSurgeGrace)
	destination := servingEnginePod(2)
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1, 2}, []int32{0}, source, destination)

	f.pass()

	if got := f.surgePods(); len(got) != 1 {
		t.Fatalf("the roll must open its surge beside a migration's draining source, got %v", got)
	}
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold may stand on a migration source's own pod, got %+v", hold)
	}
}

// healedEnginePod is the pod of Instance idx on revision rev whose runner
// restarted twice after readySince and has been Ready again, and serving,
// since readyAgain: the kubelet's record carries the last termination, of
// a run that itself began after the row entered Ready.
func healedEnginePod(idx int32, rev string, readySince, readyAgain time.Time) *corev1.Pod {
	pod := liveEnginePod("llama-70b", "prod", idx, 0, rev, readySince.Add(-time.Minute))
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: true, RestartCount: 2,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "Error",
			StartedAt:  metav1.NewTime(readySince.Add(time.Minute)),
			FinishedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second)),
		}},
	}}
	servingSince(pod, readyAgain)
	return pod
}

// TestReconcile_HealedRunnerStopsHoldingTheFloor pins the floor's release
// under SurgeThenDrain maxUnavailable 0: Instance 0 is on the target with a
// pod whose runner restarted twice after the row entered Ready and serves
// again on the same row, so its anchor never moves; Instance 1 is at
// Step=Surge with its replacement past the promote bar. While the pod has
// been Ready again for less than the window the Instance holds its slot,
// the Component is below its floor, the drain gate is not asked, the
// source keeps serving and the Budget hold names the Instance. Once the
// pod has held Ready for the window it serves: the gate is consulted with
// the source, the source leaves rotation and no hold stands.
//
// Cells: instance/Update/Surge/gate.deny[Budget]/before
func TestReconcile_HealedRunnerStopsHoldingTheFloor(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const window = time.Minute
	cases := []struct {
		name       string
		readyAgain time.Time
		held       bool
	}{
		{name: "Ready again for less than the window, the floor holds", readyAgain: now.Add(-window / 2), held: true},
		{name: "Ready again for the window, the source leaves rotation", readyAgain: now.Add(-window)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-10 * time.Minute)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 1},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev",
					TargetRevision: "llama-70b-engine-newtarget", PodCount: 2, ServingPodCount: 1,
					Operation: &types.InstanceOperation{
						ID: "update-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget", Strategy: types.UpdateStrategySurgeThenDrain,
						StartedAt: metav1.NewTime(now.Add(-5 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-5 * time.Minute)),
						Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
					}},
			}
			healed := healedEnginePod(0, "newtarget", readySince, tc.readyAgain)
			replacement := liveEnginePod("llama-70b", "prod", 1, 1, "newtarget", now.Add(-5*time.Minute))
			replacement.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: constants.MainContainerName, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-5 * time.Minute))}},
			}}
			servingSince(replacement, now.Add(-4*time.Minute))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, healed, replacement)
			f.in.StuckPodGrace = window
			f.in.DrainHolds = &types.DrainHolds{}
			f.plan.RestartPolicy = types.RestartPolicyNone
			var asked [][]string
			f.in.DrainGate = func(sourcePods []string) (bool, types.RolloutHoldGate, string) {
				asked = append(asked, sourcePods)
				return true, "", ""
			}
			source := servingEnginePod(1)
			sourceServing := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return podreadiness.IsServing(fresh)
			}

			f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				if len(asked) != 0 {
					t.Fatalf("the drain gate was consulted while the Component was below its floor: %v", asked)
				}
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "no source leaves rotation") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the Component must report the floor's Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
					t.Fatalf("a withheld drain must keep Instance 1 at Step=Surge, got %+v", row)
				}
				if !sourceServing() {
					t.Fatalf("a withheld drain must leave the source in rotation")
				}
				return
			}
			if len(asked) != 1 || len(asked[0]) != 1 || asked[0][0] != source.Name {
				t.Fatalf("the drain gate must be consulted once with the source pod, got %v", asked)
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("an Instance that serves again holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurgeDrain {
				t.Fatalf("an admitted drain must move Instance 1 to Step=SurgeDrain, got %+v", row)
			}
			if sourceServing() {
				t.Fatalf("an admitted drain must take the source out of rotation")
			}
		})
	}
}

// darkSince marks pod Running with its runner up but failing readiness
// since at: ContainersReady and PodReady False from then, the serving
// gate written at promotion still True, no restart on its record.
func darkSince(pod *corev1.Pod, at time.Time) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: false,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at.Add(-time.Hour))}},
	}}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at)},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at.Add(-time.Hour))},
	}
}

// crashLoopingSince marks pod Running with its runner parked in
// CrashLoopBackOff: one restart on its record, the last run exited non-zero
// at lastCrash, ContainersReady and PodReady False from then, the serving
// gate written at promotion still True.
func crashLoopingSince(pod *corev1.Pod, lastCrash time.Time) {
	darkSince(pod, lastCrash)
	pod.Status.ContainerStatuses[0].RestartCount = 1
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: evidence.ReasonCrashLoop}}
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 1, Reason: "Error",
		StartedAt:  metav1.NewTime(lastCrash.Add(-10 * time.Second)),
		FinishedAt: metav1.NewTime(lastCrash),
	}}
}

// TestReconcile_CrashLoopingRolledInstanceHoldsItsSlot pins the budget's
// reading of an Instance the roll moved onto the target whose promoted pod
// is parked in CrashLoopBackOff with its last crash dated before the row's
// Ready anchor, under RecreatePod maxUnavailable 1: Instance 0 is Ready on
// the target with that pod, Instance 1 Ready and serving on the prior
// revision. The pod has been unready for the stuck-pod grace, but a
// container the kubelet parked is never dark: Instance 0 keeps its slot,
// the fresh start on Instance 1 is denied by a Budget hold naming
// Instance 0, and Instance 1's pod stays in rotation. The same pod with
// its runner running and failing readiness is dark, and the start on
// Instance 1 is admitted past it.
//
// Cells: instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/gate.deny[Budget]/before
func TestReconcile_CrashLoopingRolledInstanceHoldsItsSlot(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const grace = time.Minute
	cases := []struct {
		name  string
		shape func(pod *corev1.Pod, since time.Time)
		held  bool
	}{
		{name: "parked in CrashLoopBackOff, the slot holds", shape: crashLoopingSince, held: true},
		{name: "running and failing readiness, the Instance is dark", shape: darkSince},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-2 * grace)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 0},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-priorrev",
					PodCount: 1, ServingPodCount: 1},
			}
			promoted := liveEnginePod("llama-70b", "prod", 0, 0, "newtarget", readySince.Add(-time.Minute))
			tc.shape(promoted, readySince.Add(-time.Second))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, promoted)
			f.plan.UpdateStrategy = types.UpdateStrategy{
				Type:          types.UpdateStrategyRecreatePod,
				RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
			}
			f.plan.RestartPolicy = types.RestartPolicyNone
			f.in.StuckPodGrace = grace
			// The roll is mid-way: the Component's current revision is still
			// the prior one, so a pod parked on the target is not a wedge the
			// restart pass repairs on the current revision.
			f.in.ObservedState.CurrentRevision = "llama-70b-engine-priorrev"
			source := servingEnginePod(1)
			sourceLive := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return fresh.DeletionTimestamp == nil
			}

			f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "unavailability budget 1 exhausted") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the start on Instance 1 must be denied by the Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation != nil {
					t.Fatalf("Instance 1 must not start while Instance 0 holds the slot, got %+v", row)
				}
				if !sourceLive() {
					t.Fatal("Instance 1's pod must stay while Instance 0 holds the slot")
				}
				return
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("a dark Instance on the target holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
				t.Fatalf("the start on Instance 1 must be admitted past a dark Instance, got %+v", row)
			}
		})
	}
}

// TestReconcile_DarkRolledInstanceHoldsNoFloor pins the floor's reading of
// an Instance the roll moved onto the target whose promoted pod served
// and then failed readiness, under SurgeThenDrain maxUnavailable 0:
// Instance 0 is Ready on the target with that pod, Instance 1 at
// Step=Surge with its replacement past the promote bar. While the pod has
// been unready for less than the stuck-pod grace the Instance holds its
// slot: the Component is below its floor, the drain gate is not asked,
// the source keeps serving, the Budget hold names the Instance and the
// pass wakes for the grace left. Once the pod has been unready for the
// grace it is dark, and nothing it does lifts the shortfall: the gate is
// consulted with the source, the source leaves rotation and no hold
// stands.
//
// Cells: instance/Update/Surge/gate.deny[Budget]/before, instance/Ready/pod.runningNotReady[source]/after@T-ready-surge
func TestReconcile_DarkRolledInstanceHoldsNoFloor(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const grace = time.Minute
	cases := []struct {
		name       string
		unreadyFor time.Duration
		held       bool
	}{
		{name: "unready inside the grace, the floor holds", unreadyFor: grace / 2, held: true},
		{name: "unready for the grace, the source leaves rotation", unreadyFor: grace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			readySince := now.Add(-10 * time.Minute)
			rows := []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-newtarget",
					ReadySince: &metav1.Time{Time: readySince}, PodCount: 1, ServingPodCount: 0},
				{Index: 1, Incarnation: 1, Phase: types.InstancePhaseUpdating, RunningRevision: "llama-70b-engine-priorrev",
					TargetRevision: "llama-70b-engine-newtarget", PodCount: 2, ServingPodCount: 1,
					Operation: &types.InstanceOperation{
						ID: "update-1", Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge,
						TargetRevision: "llama-70b-engine-newtarget", Strategy: types.UpdateStrategySurgeThenDrain,
						StartedAt: metav1.NewTime(now.Add(-5 * time.Minute)), LastProgressAt: metav1.NewTime(now.Add(-5 * time.Minute)),
						Deadline: metav1.NewTime(now.Add(30 * time.Minute)),
					}},
			}
			dark := liveEnginePod("llama-70b", "prod", 0, 0, "newtarget", readySince.Add(-time.Minute))
			darkSince(dark, now.Add(-tc.unreadyFor))
			replacement := liveEnginePod("llama-70b", "prod", 1, 1, "newtarget", now.Add(-5*time.Minute))
			replacement.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: constants.MainContainerName, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-5 * time.Minute))}},
			}}
			servingSince(replacement, now.Add(-4*time.Minute))
			f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, dark, replacement)
			f.in.StuckPodGrace = grace
			f.in.DrainHolds = &types.DrainHolds{}
			f.plan.RestartPolicy = types.RestartPolicyNone
			var asked [][]string
			f.in.DrainGate = func(sourcePods []string) (bool, types.RolloutHoldGate, string) {
				asked = append(asked, sourcePods)
				return true, "", ""
			}
			source := servingEnginePod(1)
			sourceServing := func() bool {
				fresh := &corev1.Pod{}
				err := f.c.Get(context.Background(), client.ObjectKeyFromObject(source), fresh)
				if apierrors.IsNotFound(err) {
					return false
				}
				if err != nil {
					t.Fatalf("read the source: %v", err)
				}
				return podreadiness.IsServing(fresh)
			}

			res := f.pass()

			row := f.in.ObservedState.Instance(1)
			if tc.held {
				if len(asked) != 0 {
					t.Fatalf("the drain gate was consulted while the Component was below its floor: %v", asked)
				}
				hold := f.lastHold()
				if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
					!strings.Contains(hold.Reason, "no source leaves rotation") || !holdNamesInstance(hold, 0) {
					t.Fatalf("the Component must report the floor's Budget hold naming Instance 0, got %+v", hold)
				}
				if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
					t.Fatalf("a withheld drain must keep Instance 1 at Step=Surge, got %+v", row)
				}
				if !sourceServing() {
					t.Fatalf("a withheld drain must leave the source in rotation")
				}
				if left := grace - tc.unreadyFor; res.RequeueAfter <= 0 || res.RequeueAfter > left {
					t.Fatalf("the pass must wake for the grace left (%s), got %+v", left, res)
				}
				return
			}
			if len(asked) != 1 || len(asked[0]) != 1 || asked[0][0] != source.Name {
				t.Fatalf("the drain gate must be consulted once with the source pod, got %v", asked)
			}
			if hold := f.lastHold(); hold != nil {
				t.Fatalf("a dark Instance on the target holds nothing, got %+v", hold)
			}
			if row == nil || row.Operation == nil || row.Operation.Step != types.UpdateStepSurgeDrain {
				t.Fatalf("an admitted drain must move Instance 1 to Step=SurgeDrain, got %+v", row)
			}
			if sourceServing() {
				t.Fatalf("an admitted drain must take the source out of rotation")
			}
		})
	}
}

// TestReconcile_UpdateAdmissionConsultsTheGateWithTheRowRevision pins what
// the admission tells the coordination gate about a fresh start: the
// revision the Instance's row runs now. Two Instances on different
// revisions each reach the gate under their own.
func TestReconcile_UpdateAdmissionConsultsTheGateWithTheRowRevision(t *testing.T) {
	scheme := makeScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	deps := types.Deps{Client: c}

	in := minimalInput(t)
	in.DesiredSpec.Replicas = 2
	in.ObservedState.InstanceStatuses = []types.InstanceStatus{
		{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-reva", PodCount: 1, ServingPodCount: 1},
		{Index: 1, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: "llama-70b-engine-revb", PodCount: 1, ServingPodCount: 1},
	}
	consulted := map[int32][]string{}
	in.UpdateGate = func(index int32, fromRevision string, _ types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consulted[index] = append(consulted[index], fromRevision)
		return false, types.RolloutHoldGateRatio, "projected serving ratio leaves the band"
	}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
			{Index: 1, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(2), MaxUnavailable: intOrStringInt(0)},
		},
	}
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}
	if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	for _, row := range in.ObservedState.InstanceStatuses {
		if got := consulted[row.Index]; !slices.Equal(got, []string{row.RunningRevision}) {
			t.Errorf("gate asked about instance %d with revisions %v, want [%s]", row.Index, got, row.RunningRevision)
		}
	}
	if len(consulted) != len(in.ObservedState.InstanceStatuses) {
		t.Errorf("gate asked about %d distinct instances, want %d", len(consulted), len(in.ObservedState.InstanceStatuses))
	}
}

// TestReconcile_GangWithLostWorker_RollReplacesItUnderTheGroupBudget:
// two leader+worker gangs roll by recreate under an unavailability budget
// of one, with a rolling group's gate in front of the Component, and the
// worker of the gang the roll has not reached is taken away by its node.
// The gang serves nothing as a whole, so the group's serving count already
// carries it as the one Instance unavailable; its repair is left to the
// roll, because the gang is off the roll target. The roll's own recreate
// of that gang takes nothing further out of serving, so it must open
// without paying the budget a second time: the gang is replaced onto the
// new revision and the roll finishes, whether the worker is lost before
// the push or once the healthy gang has already landed. No repair is
// recorded for the gang, the roll stays inside its budget, every pod
// created after the loss runs the new revision, and no serving gang is
// taken down while the broken one is out of the count.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_GangWithLostWorker_RollReplacesItUnderTheGroupBudget(t *testing.T) {
	const replicas = 2
	const healthy, broken = int32(0), int32(replicas - 1)
	for _, tc := range []struct {
		name          string
		lostAfterLand bool
	}{
		{name: "worker lost before the push"},
		{name: "worker lost once the healthy gang landed", lostAfterLand: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := types.RestartPolicyRecreateInstance
			h := offTargetCrashHarness(t, true, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			consults, denials := 0, 0
			groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
			h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				allowed, gate, reason := groupGate(index, from, strategy, inFlight)
				if !allowed {
					denials++
				}
				return allowed, gate, reason
			}
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			if !tc.lostAfterLand {
				breakInstance(t, h, broken, true, gangMemberLost)
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				requireDarkInstanceRollsFirst(t, h, broken, []int32{healthy}, nil, types.UpdateStrategyRecreatePod, 0, 1, done)
				if consults == 0 || denials == 0 {
					t.Fatalf("gate consults = %d, denials = %d: the healthy gang's start is still put to the gate, and held while the broken gang is out of the serving count", consults, denials)
				}
				return
			}
			h.setTarget(h.revFixed, fixedImage)
			landedFirst := func() bool {
				return h.untouchedOn(healthy, h.revFixed) && h.instanceServes(healthy) && h.untouchedOn(broken, h.revV1)
			}
			if !h.run(60, landedFirst) {
				h.dumpState("first gang")
				t.Fatalf("the healthy gang never landed on the fixed revision with the other gang still untouched")
			}
			breakInstance(t, h, broken, true, gangMemberLost)
			h.events = nil
			lostAt := h.clk.Now()
			consults, denials = 0, 0
			fixedHash := query.RevisionOf(h.revFixed).Hash()
			invariant := func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				for _, pod := range h.livePods() {
					if pod.CreationTimestamp.Time.After(lostAt) && (pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage) {
						h.dumpState("pod created off the fix")
						t.Fatalf("pod %s was created on %s after the loss; the roll owns the rebuild", pod.Name, pod.Spec.Containers[0].Image)
					}
				}
			}
			if !h.runWithInvariant(100, done, invariant) {
				h.dumpState("after the loss")
				t.Fatalf("the gang short of its worker was never replaced: the roll holds on %+v", h.lastHold())
			}
			if h.sawEvent(types.EventReasonRestartTriggered) {
				t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0: the broken gang is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
			}
		})
	}
}

// TestReconcile_InstanceWithNoPodLeft_RollReplacesItUnderTheGroupBudget:
// three single-pod Instances roll by recreate under an unavailability
// budget of one, with a rolling group's gate in front of the Component,
// and the only pod of an Instance the roll has not reached is deleted.
// The Instance serves nothing, so the group's serving count already
// carries it as the one Instance unavailable; its repair is left to the
// roll, because the Instance is off the roll target. The roll's own
// recreate of that Instance takes nothing further out of serving, so it
// must open without paying the budget a second time: the Instance is
// rebuilt onto the new revision and the roll finishes, whether the pod
// is lost as the push lands or once the first Instance has already
// landed. No repair is recorded, the roll stays inside its budget, every
// pod created after the loss runs the new revision, and no serving
// Instance is taken down while the lost one is out of the count.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_InstanceWithNoPodLeft_RollReplacesItUnderTheGroupBudget(t *testing.T) {
	const replicas = 3
	const broken = int32(replicas - 1)
	serving := []int32{0, 1}
	for _, policy := range []types.RestartPolicy{types.RestartPolicyRecreateInstance, types.RestartPolicyNone} {
		for _, tc := range []struct {
			name          string
			lostAfterLand bool
		}{
			{name: "the only pod lost as the push lands"},
			{name: "the only pod lost once the first Instance landed", lostAfterLand: true},
		} {
			t.Run(string(policy)+"/"+tc.name, func(t *testing.T) {
				h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
				consults, denials := 0, 0
				groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
				h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
					allowed, gate, reason := groupGate(index, from, strategy, inFlight)
					if !allowed {
						denials++
					}
					return allowed, gate, reason
				}
				done := func() bool { return h.settledOn(h.revFixed, replicas) }
				if !tc.lostAfterLand {
					breakInstance(t, h, broken, false, podSetLost)
					h.events = nil
					h.setTarget(h.revFixed, fixedImage)
					requireDarkInstanceRollsFirst(t, h, broken, serving, nil, types.UpdateStrategyRecreatePod, 0, 1, done)
					if consults == 0 {
						t.Fatalf("gate consults = 0: a serving Instance's start is still put to the gate")
					}
					if denials != 0 {
						t.Fatalf("gate denials = %d, want 0: the lost Instance rolls first and pays no unavailability, and a serving Instance's start reaches the gate only once the budget has room; last hold %+v", denials, h.lastHold())
					}
					return
				}
				h.setTarget(h.revFixed, fixedImage)
				landedFirst := func() bool {
					return h.untouchedOn(0, h.revFixed) && h.instanceServes(0) && h.untouchedOn(1, h.revV1) && h.untouchedOn(broken, h.revV1)
				}
				if !h.run(60, landedFirst) {
					h.dumpState("first Instance")
					t.Fatalf("the first Instance never landed on the fixed revision with the other two still untouched")
				}
				breakInstance(t, h, broken, false, podSetLost)
				h.events = nil
				lostAt := h.clk.Now()
				consults, denials = 0, 0
				fixedHash := query.RevisionOf(h.revFixed).Hash()
				invariant := func() {
					if h.repairInFlight() {
						h.dumpState("repair opened")
						t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
					}
					rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
					for _, pod := range h.livePods() {
						if pod.CreationTimestamp.Time.After(lostAt) && (pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage) {
							h.dumpState("pod created off the fix")
							t.Fatalf("pod %s was created on %s after the loss; the roll owns the rebuild", pod.Name, pod.Spec.Containers[0].Image)
						}
					}
				}
				if !h.runWithInvariant(100, done, invariant) {
					h.dumpState("after the loss")
					t.Fatalf("the Instance with no pod left was never replaced: the roll holds on %+v", h.lastHold())
				}
				if h.sawEvent(types.EventReasonRestartTriggered) {
					t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
				}
				if denials != 0 {
					t.Fatalf("gate denials = %d, want 0: the lost Instance is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
				}
			})
		}
	}
}

// TestReconcile_InstanceWhosePodStaysTerminating_RollOpensItsRecreateUnderTheGroupBudget:
// three single-pod Instances roll by recreate under an unavailability
// budget of one, with a rolling group's gate in front of the Component.
// Once the first Instance has landed, the only pod of the last Instance
// is deleted while the kubelet under it is gone, so the pod stays
// Terminating and the Instance serves nothing for as long as that
// lasts. The group's serving count already carries the Instance as the
// one unavailable, and nothing rebuilds it while its pod name is held,
// so the roll's recreate of it must open without asking the gate: the
// row carries the recreate, which waits for the pod to go, and no serving
// Instance is taken down meanwhile. Once the kubelet returns and the pod
// goes, the Instance is rebuilt on the new revision and the roll
// finishes, no repair recorded and no start charged twice.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_InstanceWhosePodStaysTerminating_RollOpensItsRecreateUnderTheGroupBudget(t *testing.T) {
	const replicas = 3
	const broken = int32(replicas - 1)
	for _, policy := range []types.RestartPolicy{types.RestartPolicyRecreateInstance, types.RestartPolicyNone} {
		t.Run(string(policy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			consults, denials := 0, 0
			groupGate := rollingGroupGate(h, replicas, 0, 1, &consults)
			h.gate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
				allowed, gate, reason := groupGate(index, from, strategy, inFlight)
				if !allowed {
					denials++
				}
				return allowed, gate, reason
			}
			h.setTarget(h.revFixed, fixedImage)
			landedFirst := func() bool {
				return h.untouchedOn(0, h.revFixed) && h.instanceServes(0) && h.untouchedOn(1, h.revV1) && h.untouchedOn(broken, h.revV1)
			}
			if !h.run(60, landedFirst) {
				h.dumpState("first Instance")
				t.Fatalf("the first Instance never landed on the fixed revision with the other two still untouched")
			}
			lost := h.podsOf(broken)
			if len(lost) != 1 {
				t.Fatalf("instance %d must hold one pod, got %d", broken, len(lost))
			}
			h.loseNodeUnder(broken, "")
			breakInstance(t, h, broken, false, podSetLost)
			h.events = nil
			consults, denials = 0, 0
			recreateOpen := func() bool {
				for _, row := range h.irStatuses() {
					if row.Index == broken {
						return row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate && row.Operation.TargetRevision == h.revFixed.Name
					}
				}
				return false
			}
			stillHeld := func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				if !h.untouchedOn(1, h.revV1) || !h.instanceServes(1) {
					h.dumpState("serving peer taken")
					t.Fatalf("the serving Instance 1 was taken by the roll while the lost Instance %d is out of the count", broken)
				}
			}
			if !h.runWithInvariant(8, recreateOpen, stillHeld) {
				h.dumpState("pod still terminating")
				t.Fatalf("the roll never opened the recreate of Instance %d while its pod stays Terminating: last hold %+v, gate denials %d", broken, h.lastHold(), denials)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0: the lost Instance is already the one Instance out of the serving count, so its own recreate pays no unavailability; last hold %+v", denials, h.lastHold())
			}
			delete(h.kubeletGone, lost[0].Name)
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			if !h.runWithInvariant(100, done, func() {
				if h.repairInFlight() {
					h.dumpState("repair opened")
					t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
				}
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
			}) {
				h.dumpState("after the kubelet returned")
				t.Fatalf("the roll never finished once the Terminating pod went: last hold %+v", h.lastHold())
			}
			if h.sawEvent(types.EventReasonRestartTriggered) {
				t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
			}
			if denials != 0 {
				t.Fatalf("gate denials = %d, want 0 once the lost Instance is rebuilt and the gate reads it serving; last hold %+v", denials, h.lastHold())
			}
		})
	}
}

// TestReconcile_RolledInstanceWhosePodTheKubeletRefused_RollRebuildsItUnderItsOwnBudgetSlot:
// four single-pod Instances roll by recreate under an unavailability
// budget of one. Once the third Instance has landed on version 2 and
// serves, its node refuses the pod: the kubelet reports it Failed with
// OutOfcpu and the object stays in the API, holding the Instance's pod
// name. The Instance is down, so the roll must not take the fourth
// Instance down beside it, and the budget hold must say so; but the
// Instance must not hold the roll for good either. Under restart policy
// None the restart pass rebuilds nothing, so the refused pod has to be
// read as no pod at all: the status publication writes the row Pending,
// the Create pass deletes the refused pod with an event naming it and
// its reason and rebuilds the Instance on version 2 under the budget
// slot its own outage already holds, and the roll finishes with four of
// four on version 2. Under RecreateInstanceOnPodRestart the restart pass
// rebuilds the Instance at once, as it does for any Failed pod of a
// Ready row, and the roll finishes the same way.
//
// Cells: instance/Ready/pod.admissionRejected[OutOfResource]/before, instance/Ready/gate.deny[Budget]/before
func TestReconcile_RolledInstanceWhosePodTheKubeletRefused_RollRebuildsItUnderItsOwnBudgetSlot(t *testing.T) {
	const replicas = 4
	const refused = int32(2)
	const last = int32(3)
	for _, policy := range []types.RestartPolicy{types.RestartPolicyNone, types.RestartPolicyRecreateInstance} {
		t.Run(string(policy), func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, 1, policy, replicas)
			h.setTarget(h.revFixed, fixedImage)
			threeLanded := func() bool {
				for idx := int32(0); idx <= refused; idx++ {
					if !h.untouchedOn(idx, h.revFixed) || !h.instanceServes(idx) {
						return false
					}
				}
				return h.untouchedOn(last, h.revV1) && h.instanceServes(last)
			}
			if !h.run(80, threeLanded) {
				h.dumpState("three landed")
				t.Fatalf("the first three Instances never landed on the fixed revision with the last one still untouched on v1")
			}
			pod := h.rejectPod(refused, "OutOfcpu")
			h.events = nil
			h.holds = nil
			done := func() bool { return h.settledOn(h.revFixed, replicas) }
			budgetHoldNamedIt := false
			invariant := func() {
				rollStaysWithinBudget(t, h, types.UpdateStrategyRecreatePod, 0, 1)
				if hold := h.lastHold(); hold != nil && hold.Gate == types.RolloutHoldGateBudget &&
					strings.Contains(hold.Reason, fmt.Sprintf("Instance %d on revision %s not serving", refused, h.revFixed.Name)) {
					budgetHoldNamedIt = true
				}
				if !h.instanceServes(refused) && (!h.untouchedOn(last, h.revV1) || !h.instanceServes(last)) {
					h.dumpState("last Instance taken")
					t.Fatalf("the roll took Instance %d while Instance %d serves nothing: the refused Instance is the one the budget allows down", last, refused)
				}
			}
			if !h.runWithInvariant(60, done, invariant) {
				h.dumpState("after the refusal")
				t.Fatalf("the roll never finished after the kubelet refused Instance %d's pod: last hold %+v", refused, h.lastHold())
			}
			for _, live := range h.livePods() {
				if live.UID == pod.UID {
					t.Fatalf("the refused pod %s is still in the API; nothing deleted it", pod.Name)
				}
			}
			restarted := h.sawEvent(types.EventReasonRestartTriggered)
			switch policy {
			case types.RestartPolicyNone:
				if restarted {
					t.Fatalf("restart policy None rebuilds nothing on its own, yet a restart was recorded: %v", h.events)
				}
				if !budgetHoldNamedIt {
					t.Fatalf("no Budget hold named Instance %d as the one not serving while the roll waited; holds: %+v", refused, h.holds)
				}
				if !h.sawEventWith(types.EventReasonTerminalPodRecycled, pod.Name) || !h.sawEventWith(types.EventReasonTerminalPodRecycled, "OutOfcpu") {
					t.Fatalf("no event named the refused pod %s and its reason OutOfcpu: %v", pod.Name, h.events)
				}
			case types.RestartPolicyRecreateInstance:
				if !restarted {
					t.Fatalf("restart policy RecreateInstanceOnPodRestart rebuilds a Ready Instance whose pod is Failed, yet no restart was recorded: %v", h.events)
				}
			}
		})
	}
}

// TestReconcile_InstanceStillOnTheOldRevisionWhosePodTheKubeletRefused_RollRebuildsIt:
// four single-pod Instances roll in place under an unavailability budget
// of one and restart policy RecreateInstanceOnPodRestart. While Instance
// 0's in-place step is open, the node of Instance 3, which the roll has
// not reached, refuses its pod: the kubelet reports it Failed with
// OutOfcpu and the object stays in the API under the Instance's pod
// name. The budget holds a start on Instance 3 while Instance 0 is in
// flight, and with no pod left that could serve, the status publication
// writes the row Pending. The row is off the roll target, so the restart
// pass leaves it to the roll, and the roll's rebuild of a row with no
// live pod is the Create pass's under every restart policy: it deletes
// the refused pod with an event naming it and its reason and rebuilds
// the Instance on version 2 under the slot its own outage already holds.
// The roll finishes with four of four on version 2, the refused pod is
// gone, and no repair was recorded.
//
// Cells: instance/Ready/pod.admissionRejected[OutOfResource]/before, instance/Ready/gate.deny[Budget]/before
func TestReconcile_InstanceStillOnTheOldRevisionWhosePodTheKubeletRefused_RollRebuildsIt(t *testing.T) {
	const replicas = 4
	const refused = int32(3)
	h := offTargetCrashHarness(t, false, types.UpdateStrategyInPlaceIfPossible, 0, 1, types.RestartPolicyRecreateInstance, replicas)
	h.setTarget(h.revFixed, fixedImage)
	firstStepOpen := func() bool {
		row := h.instance(0)
		return row != nil && row.Phase == types.InstancePhaseUpdating &&
			h.untouchedOn(refused, h.revV1) && h.instanceServes(refused)
	}
	if !h.run(10, firstStepOpen) {
		h.dumpState("first step")
		t.Fatalf("Instance 0's in-place step never opened with Instance %d still serving v1", refused)
	}
	pod := h.rejectPod(refused, "OutOfcpu")
	h.events = nil
	h.holds = nil
	done := func() bool { return h.settledOn(h.revFixed, replicas) }
	invariant := func() { rollStaysWithinBudget(t, h, types.UpdateStrategyInPlaceIfPossible, 0, 1) }
	if !h.runWithInvariant(60, done, invariant) {
		h.dumpState("after the refusal")
		t.Fatalf("the roll never finished after the kubelet refused Instance %d's pod: last hold %+v", refused, h.lastHold())
	}
	for _, live := range h.livePods() {
		if live.UID == pod.UID {
			t.Fatalf("the refused pod %s is still in the API; nothing deleted it", pod.Name)
		}
	}
	if !h.sawEventWith(types.EventReasonTerminalPodRecycled, pod.Name) || !h.sawEventWith(types.EventReasonTerminalPodRecycled, "OutOfcpu") {
		t.Fatalf("no event named the refused pod %s and its reason OutOfcpu: %v", pod.Name, h.events)
	}
	if h.sawEvent(types.EventReasonRestartTriggered) {
		t.Fatalf("a row off the roll target is the roll's to rebuild, yet a repair was recorded: %v", h.events)
	}
}

func TestReconcile_AHeldReplacementAndAMissingPodReportTheBudget(t *testing.T) {
	target := "llama-70b-engine-newtarget"
	held := servingRow(0)
	held.Phase = types.InstancePhaseFailed
	held.ServingPodCount = 0
	held.TargetRevision = target
	missing := held
	missing.Index = 1
	missing.PodCount = 0
	pod := enginePod("llama-70b", "prod", 0)
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
	pod.Status.Phase = corev1.PodRunning
	f := budgetFixture(t, []types.InstanceStatus{held, missing, servingRow(2)}, 3, []int32{2}, pod)
	partition := int32(2)
	f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
	f.pass()
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != target ||
		!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 3)") ||
		!strings.Contains(hold.Reason, "Instance 0 not serving") || !strings.Contains(hold.Reason, "Instance 1 not serving") {
		t.Fatalf("the failed replacement and the missing pod must both appear in the budget hold, got %+v", hold)
	}
	if row := f.in.ObservedState.Instance(2); row == nil || row.Operation != nil {
		t.Fatalf("instance 2 must keep serving while its peers are down, got %+v", row)
	}
}

func TestReconcile_AHeldFailureWithAServingSourceLeavesRoomForAPeer(t *testing.T) {
	held := servingRow(0)
	held.Phase = types.InstancePhaseFailed
	held.TargetRevision = updateTarget().Name
	held.ServingPodCount = 0
	f := budgetFixture(t, []types.InstanceStatus{held, servingRow(1)}, 2, []int32{0, 1})
	partition := int32(1)
	f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
	store := installTestAtomicMutationStore(&f.in)

	f.pass()

	if row := store.statuses[1]; row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the source pod still serves, so instance 1 can update at a limit of one: %+v", row)
	}
}

func TestReconcile_AHeldFailureCountsWhenTheNextPodRecovers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recovered bool
	}{
		{name: "the next pod serves again", recovered: true},
		{name: "the next pod still needs an update to recover"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := servingRow(0)
			held.Phase = types.InstancePhaseFailed
			held.TargetRevision = updateTarget().Name
			held.ServingPodCount = 0
			missing := servingRow(1)
			missing.PodCount, missing.ServingPodCount = 0, 0
			peer := servingRow(2)
			peer.ServingPodCount = 0
			earlier := servingEnginePod(2)
			setPodCondition(earlier, corev1.PodReady, corev1.ConditionFalse, time.Time{})
			current := earlier.DeepCopy()
			if tc.recovered {
				current = servingEnginePod(2)
			}
			f := budgetFixture(t, []types.InstanceStatus{held, missing, peer}, 3, nil, current)
			partition := int32(2)
			f.plan.UpdateStrategy.RollingUpdate.Partition = &partition
			f.plan.UpdateStrategy.RollingUpdate.MaxUnavailable = intOrStringInt(2)
			f.deps.APIReader = f.c
			f.deps.Client = &agedPodCache{Client: f.c, pods: []corev1.Pod{*servingEnginePod(0), *earlier}}
			store := installTestAtomicMutationStore(&f.in)

			f.pass()

			op := store.statuses[2].Operation
			if !tc.recovered {
				if op == nil || op.Type != types.InstanceOperationUpdate {
					t.Fatalf("instance 2 cannot serve and needs its update, got %+v", op)
				}
				return
			}
			pod := &corev1.Pod{}
			err := f.c.Get(t.Context(), client.ObjectKeyFromObject(current), pod)
			if op != nil || err != nil || pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) {
				t.Fatalf("instances 0 and 1 are out, so instance 2 must keep serving: operation %+v, pod read %v, conditions %+v", op, err, pod.Status.Conditions)
			}
		})
	}
}

// requireStartAdmitted asserts that the fresh start on idx was admitted: an
// Update operation on its row and no hold reported.
func requireStartAdmitted(t *testing.T, f *terminatingSurgeFixture, idx int32) {
	t.Helper()
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("no hold stands when every other Instance serves, got %+v", hold)
	}
	if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the start on Instance %d must be admitted, got %+v", idx, row)
	}
}

// A failed replacement can keep a peer from updating. The hold names the
// partition when lowering it would allow a retry, and the budget when it would still deny a start.
func TestReconcile_HeldAttemptsBudgetDenialReportsThePartitionHold(t *testing.T) {
	target := "llama-70b-engine-newtarget"
	heldRow := func(pods int32) types.InstanceStatus {
		return types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, PodCount: pods,
			RunningRevision: "llama-70b-engine-priorrev", TargetRevision: target,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked, TargetRevision: target}}
	}
	standingPod := func() *corev1.Pod {
		pod := enginePod("llama-70b", "prod", 0)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		return pod
	}
	partitioned := func(f *terminatingSurgeFixture) {
		one := int32(1)
		f.plan.UpdateStrategy.RollingUpdate.Partition = &one
	}

	t.Run("the failed replacement stands", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1)}, 2, []int32{1}, standingPod())
		partitioned(f)

		f.pass()

		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateRetryBlock || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "Instance 0") || !strings.Contains(hold.Reason, "partition of 1") ||
			!strings.Contains(hold.Reason, "lower the partition") ||
			!strings.Contains(hold.Reason, "push another revision to remove the failed pod") {
			t.Fatalf("the hold must name instance 0, the partition and both recovery actions, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("Instance 1 must not start while Instance 0 is down, got %+v", row)
		}
	})

	t.Run("the failed pod is gone", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(0), servingRow(1)}, 2, []int32{1})
		partitioned(f)

		f.pass()

		requireBudgetHoldOnServingInstance(t, f, 1)
		if hold := f.lastHold(); !strings.Contains(hold.Reason, "Instance 0") {
			t.Fatalf("the budget count must name the held Instance 0, got %+v", hold)
		}
	})

	t.Run("a rolled outage joins the count", func(t *testing.T) {
		rolled := types.InstanceStatus{Index: 2, Incarnation: 1, Phase: types.InstancePhaseReady, PodCount: 1, RunningRevision: target}
		rolledPod := enginePod("llama-70b", "prod", 2)
		rolledPod.Labels[query.LabelRevisionHash] = query.RevisionFromName(target).Hash()
		rolledPod.Status.Phase = corev1.PodRunning
		rolledPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1), rolled}, 3, []int32{1}, standingPod(), rolledPod)
		partitioned(f)

		f.pass()

		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 3)") {
			t.Fatalf("a denial with mixed causes must stay the budget count, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("Instance 1 must not start while two Instances are down, got %+v", row)
		}
	})

	t.Run("zero unavailable blocks a start after release", func(t *testing.T) {
		f := budgetFixture(t, []types.InstanceStatus{heldRow(1), servingRow(1)}, 2, []int32{1}, standingPod())
		partitioned(f)
		checkZeroUnavailableHold(t, f)
	})
}

func checkZeroUnavailableHold(t *testing.T, f *terminatingSurgeFixture) {
	t.Helper()
	rolling := f.plan.UpdateStrategy.RollingUpdate
	rolling.MaxSurge = intOrStringInt(1)
	rolling.MaxUnavailable = intOrStringInt(0)
	for _, partition := range []*int32{rolling.Partition, nil} {
		rolling.Partition = partition
		f.pass()
		hold := f.lastHold()
		if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
			!strings.Contains(hold.Reason, "unavailability budget 0 exhausted") {
			t.Errorf("a zero budget prevents a start with or without the partition, got %+v", hold)
		}
		if row := f.in.ObservedState.Instance(1); row == nil || row.Operation != nil {
			t.Fatalf("instance 1 must keep serving at a limit of zero, got %+v", row)
		}
	}
}

// A stopped rebuild of an engine that served keeps its outage slot: the
// roll holds a peer start at the budget until the rebuild serves again.
func TestReconcile_StoppedRebuildOfAnEngineThatServedKeepsItsOutageSlot(t *testing.T) {
	lastReady := metav1.NewTime(time.Unix(1, 0))
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	rows[3].ReadySince = &lastReady
	rows[3].RunningRevision = "engine-new-set"
	rows[3].PodCount, rows[3].ServingPodCount = 0, 0
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2})
	_, err := workloadstatus.StampRecreating(t.Context(), f.in, 3, f.target.Name, "replace the failed set", types.UpdateStrategyRecreatePod, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	row := f.in.ObservedState.Instance(3)
	if row.Operation == nil || row.RunningRevision != "" || row.ReadySince.IsZero() {
		t.Fatalf("the failed set should retain the earlier time it served, got %+v", row)
	}
	if stopped, err := workloadstatus.StampFailedParkingAttempt(t.Context(), f.in, 3, *row.Operation, nil, ""); err != nil || !stopped {
		t.Fatalf("stopping the replacement returned %t, %v", stopped, err)
	}
	f.pass()
	if peer := f.in.ObservedState.Instance(0); peer.Operation != nil {
		t.Fatalf("engine 0 started %s while only three of four engines served", peer.Operation.Step)
	}
	requireBudgetHoldOnServingInstance(t, f, 0)
	requireHoldNames(t, f.lastHold(), "Instance 3")
	if rebuilt := f.in.ObservedState.Instance(3); rebuilt == nil || rebuilt.Phase != types.InstancePhaseCreating {
		t.Fatalf("engine 3 should rebuild while the other three serve, got %+v", rebuilt)
	}
}

// With four engines serving and one allowed down, the first update can start while the fifth engine boots.
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Creating/spec.revision/before
func TestReconcile_ScaleUpInstanceStillStartingSpendsNoBudget(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		fifth func() (*types.InstanceStatus, *corev1.Pod)
	}{
		{name: "the fifth pod is still starting", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			row := types.InstanceStatus{Index: 4, Incarnation: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods", TargetRevision: "llama-70b-engine-newtarget"}}
			return &row, liveEnginePod("llama-70b", "prod", 4, 0, "newtarget", now.Add(-10*time.Second))
		}},
		{name: "the fifth row is not published yet", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			return nil, nil
		}},
		{name: "the fifth Instance serves", fifth: func() (*types.InstanceStatus, *corev1.Pod) {
			row := servingRow(4)
			return &row, servingEnginePod(4)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fifthRow, fifthPod := tc.fifth()
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			var extra []*corev1.Pod
			if fifthRow != nil {
				rows = append(rows, *fifthRow)
			}
			if fifthPod != nil {
				extra = append(extra, fifthPod)
			}
			f := budgetFixture(t, rows, 5, []int32{0, 1, 2, 3}, extra...)

			f.pass()

			requireStartAdmitted(t, f, 0)
		})
	}
}

// A partition keeps one engine on version 1. Its outage delays the other engines only if it served.
// Cells: instance/Ready/gate.deny[Budget]/before
func TestReconcile_HeldInstanceDown_SpendsTheBudgetOnlyIfItServed(t *testing.T) {
	brokenAt := metav1.NewTime(time.Date(2025, 12, 31, 23, 59, 0, 0, time.UTC))
	createdAt := time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC)
	waiting := func(pod *corev1.Pod, reason string) *corev1.Pod {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  constants.MainContainerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
		}}
		return pod
	}
	served := func() (types.InstanceStatus, *corev1.Pod) {
		row := servingRow(0)
		row.Phase = types.InstancePhaseFailed
		row.ServingPodCount = 0
		row.LastFailure = &types.InstanceTermination{Reason: "CrashLoopBackOff", Message: "back-off restarting failed container", Time: brokenAt}
		pod := enginePod("llama-70b", "prod", 0)
		pod.CreationTimestamp = metav1.NewTime(createdAt)
		pod.Status.Phase = corev1.PodRunning
		return row, waiting(pod, "CrashLoopBackOff")
	}
	neverServed := func() (types.InstanceStatus, *corev1.Pod) {
		row := types.InstanceStatus{Index: 0, Incarnation: 1, Phase: types.InstancePhaseFailed, PodCount: 1,
			LastFailure: &types.InstanceTermination{Reason: "ImagePullBackOff", Message: "manifest unknown", Time: brokenAt}}
		return row, waiting(liveEnginePod("llama-70b", "prod", 0, 0, "priorrev", createdAt), "ImagePullBackOff")
	}
	cases := []struct {
		name   string
		engine func() (types.InstanceStatus, *corev1.Pod)
		held   bool
	}{
		{name: "engine 0 served, then its runner crashed", engine: served, held: true},
		{name: "engine 0 never served: its first create failed", engine: neverServed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row, pod := tc.engine()
			rows := []types.InstanceStatus{row, servingRow(1), servingRow(2), servingRow(3), servingRow(4)}
			f := budgetFixture(t, rows, 5, []int32{1, 2, 3, 4}, pod)
			partition := int32(1)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 1)
				return
			}
			requireStartAdmitted(t, f, 1)
		})
	}
}

// Each of four fresh starts needs the pause gate's approval before it can spend budget.
//
// Cells: instance/Ready/spec.pauseTrue/before
func TestReconcile_PausedRollOpensOnlyTheStartsThatFinishTheOpenBatch(t *testing.T) {
	cases := []struct {
		name  string
		gate  *bool
		check func(t *testing.T, f *terminatingSurgeFixture, started, asked int)
	}{
		{name: "no pause gate wired: nothing starts", check: assertPausedRollWithoutAGateStartsNothing},
		{name: "the next start would open a new batch: nothing starts", gate: ptr.To(false), check: assertPausedRollAskedForEveryStartAndOpenedNone},
		{name: "the start finishes the open batch: the first Instance starts", gate: ptr.To(true), check: assertPausedRollOpensTheFirstInstance},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			f := budgetFixture(t, rows, 4, []int32{0, 1, 2, 3})
			f.plan.Paused = true
			asked := 0
			if tc.gate != nil {
				answer := *tc.gate
				f.in.PauseGate = func() bool {
					asked++
					return answer
				}
			}

			f.pass()

			tc.check(t, f, updateStartsBelow(f, 4), asked)
		})
	}
}

// updateStartsBelow counts the Instances below n whose row holds an Update
// operation: the starts the pass opened.
func updateStartsBelow(f *terminatingSurgeFixture, n int32) int {
	started := 0
	for idx := int32(0); idx < n; idx++ {
		if row := f.in.ObservedState.Instance(idx); row != nil && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
			started++
		}
	}
	return started
}

func assertPausedRollWithoutAGateStartsNothing(t *testing.T, f *terminatingSurgeFixture, started, _ int) {
	t.Helper()
	if started != 0 || len(f.holds) != 0 {
		t.Fatalf("with no pause gate a paused Component starts nothing and runs no update pass, got %d started, holds %v", started, f.holds)
	}
}

func assertPausedRollAskedForEveryStartAndOpenedNone(t *testing.T, f *terminatingSurgeFixture, started, asked int) {
	t.Helper()
	if started != 0 || asked != 4 || len(f.holds) != 1 || f.holds[0] != nil {
		t.Fatalf("every start must be asked of the pause gate and none opened, with no hold reported: started %d, asked %d, holds %v", started, asked, f.holds)
	}
}

func assertPausedRollOpensTheFirstInstance(t *testing.T, f *terminatingSurgeFixture, started, _ int) {
	t.Helper()
	if started != 1 {
		t.Fatalf("the first Instance starts under the pause and the budget holds the rest, got %d started", started)
	}
	if row := f.in.ObservedState.Instance(0); row == nil || row.Operation == nil || row.Operation.Type != types.InstanceOperationUpdate {
		t.Fatalf("the start on Instance 0 must be admitted under the pause, got %+v", row)
	}
	// A start opened this pass, so the budget denial of the next Instance
	// is not reported, as it is not unpaused.
	if hold := f.lastHold(); hold != nil {
		t.Fatalf("progress clears the budget denial of the Instances after the start, got %+v", hold)
	}
}

// TestReconcile_BrokenStableInstanceHoldsTheCanarySplit: 8 engines under
// RecreatePod with 1 Instance allowed down; engine 0's runner crashes at
// every start, or its image cannot be pulled, and under restart policy None
// with no grace configured no repair opens, so the Instance stays down. A
// canary step then holds 7 Instances and releases engine 7. Engine 0 is
// one Instance down already, so the split's rebuild of engine 7 waits on
// the unavailability budget; with engine 0 serving, the split starts.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Ready/pod.waiting[CrashLoopBackOff]/before, instance/Ready/pod.waiting[ImagePullBackOff]/before
func TestReconcile_BrokenStableInstanceHoldsTheCanarySplit(t *testing.T) {
	waitingPod := func(reason string) func(idx int32) *corev1.Pod {
		return func(idx int32) *corev1.Pod {
			pod := enginePod("llama-70b", "prod", idx)
			pod.CreationTimestamp = metav1.NewTime(time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC))
			pod.Status.Phase = corev1.PodPending
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  constants.MainContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
			}}
			return pod
		}
	}
	cases := []struct {
		name   string
		engine func(idx int32) *corev1.Pod
		held   bool
	}{
		{name: "engine 0 crashes at every start", engine: waitingPod("CrashLoopBackOff"), held: true},
		{name: "engine 0's image cannot be pulled", engine: waitingPod("ImagePullBackOff"), held: true},
		{name: "engine 0 serves", engine: servingEnginePod},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]types.InstanceStatus, 0, 8)
			for idx := int32(0); idx < 8; idx++ {
				rows = append(rows, servingRow(idx))
			}
			if tc.held {
				rows[0].ServingPodCount = 0
			}
			f := budgetFixture(t, rows, 8, []int32{1, 2, 3, 4, 5, 6, 7}, tc.engine(0))
			partition := int32(7)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 7)
				return
			}
			requireStartAdmitted(t, f, 7)
		})
	}
}

// TestReconcile_CrashLoopingStableInstanceHoldsTheRollBetweenItsCrashes: 4
// engines under RecreatePod with 1 Instance allowed down and a 30 s
// minReadySeconds window; engine 0's runner restarted after the Instance
// entered Ready and is Ready again, a crash loop read between two of its
// crashes. A canary step holds 3 Instances and releases engine 3. Engine 0
// has not held Ready for the window, so it counts as down and the start
// on engine 3 waits; once engine 0 has held Ready for the window the start
// is admitted.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Ready/pod.containerRestart/before
func TestReconcile_CrashLoopingStableInstanceHoldsTheRollBetweenItsCrashes(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	readySince := now.Add(-10 * time.Minute)
	restartedPod := func(readyAgainFor time.Duration) *corev1.Pod {
		pod := servingEnginePod(0)
		pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
		readyAgain := now.Add(-readyAgainFor)
		pod.Status.ContainerStatuses[0].RestartCount = 1
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second))}}
		pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt:  metav1.NewTime(now.Add(-time.Hour)),
			FinishedAt: metav1.NewTime(readyAgain.Add(-3 * time.Second)),
		}}
		for i := range pod.Status.Conditions {
			switch pod.Status.Conditions[i].Type {
			case corev1.ContainersReady, corev1.PodReady:
				pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(readyAgain)
			}
		}
		return pod
	}
	cases := []struct {
		name          string
		readyAgainFor time.Duration
		held          bool
	}{
		{name: "Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, held: true},
		{name: "Ready again for the whole window", readyAgainFor: 40 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			rows[0].ReadySince = &metav1.Time{Time: readySince}
			f := budgetFixture(t, rows, 4, []int32{1, 2, 3}, restartedPod(tc.readyAgainFor))
			f.plan.MinReadySeconds = 30
			partition := int32(3)
			f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, 3)
				requireHoldNames(t, f.lastHold(), "Instance 0 not serving (pod ", "restarted since Ready, Ready again for less than the 30s window")
				return
			}
			requireStartAdmitted(t, f, 3)
		})
	}
}

// TestReconcile_CrashLoopingInstanceWithNoReadyAnchorHoldsTheRoll: 4
// engines under RecreatePod with 1 Instance allowed down and restart
// policy None; one Instance's runner dies every few seconds and the
// kubelet restarts it, and its row records no time of entry into Ready (a
// row written before the engine kept one). The pod's own record shows the
// restarts, so the Instance counts as down until it has held Ready for the
// window: a canary step's start on a serving Instance is denied while the
// held Instance is Ready again for 5 s of a 30 s window, and so is the
// drain-first start of a revert while that Instance sits on the revision
// the revert returns to. Once the pod has held Ready for the window the
// start is admitted.
//
// Cells: instance/Ready/gate.deny[Budget]/before, instance/Ready/spec.partition/before
func TestReconcile_CrashLoopingInstanceWithNoReadyAnchorHoldsTheRoll(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name          string
		onTarget      bool
		readyAgainFor time.Duration
		held          bool
		// named is what the hold says about the crash-looping Instance.
		named []string
	}{
		{name: "held by a canary step, Ready again for 5 s of a 30 s window", readyAgainFor: 5 * time.Second, held: true,
			named: []string{"Instance 0 not serving (pod ", "restarted, with no record of when the Instance entered Ready, Ready again for less than the 30s window"}},
		{name: "held by a canary step, Ready again for the whole window", readyAgainFor: 40 * time.Second},
		{name: "on the revision a revert returns to, Ready again for 5 s of a 30 s window", onTarget: true, readyAgainFor: 5 * time.Second, held: true,
			named: []string{"Instance 3 on revision ", "serving, not yet proven (pod ", "restarted, with no record of when the Instance entered Ready"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
			var f *terminatingSurgeFixture
			start := int32(3)
			if tc.onTarget {
				rows[3].RunningRevision = "llama-70b-engine-newtarget"
				f = budgetFixture(t, rows, 4, []int32{0, 1, 2}, restartedEnginePod(3, now, tc.readyAgainFor, "newtarget"))
				start = 0
			} else {
				f = budgetFixture(t, rows, 4, []int32{1, 2, 3}, restartedEnginePod(0, now, tc.readyAgainFor, ""))
				partition := int32(3)
				f.in.DesiredSpec.Pacing = &types.WorkloadPacing{Partition: &partition}
			}
			f.plan.MinReadySeconds = 30

			f.pass()

			if tc.held {
				requireBudgetHoldOnServingInstance(t, f, start)
				requireHoldNames(t, f.lastHold(), tc.named...)
				return
			}
			requireStartAdmitted(t, f, start)
		})
	}
}

// requireHoldNames requires the hold's reason to carry every text given,
// so the Instance a budget counts is named for the operator.
func requireHoldNames(t *testing.T, hold *types.RolloutHold, texts ...string) {
	t.Helper()
	for _, text := range texts {
		if hold == nil || !strings.Contains(hold.Reason, text) {
			t.Fatalf("the hold must name %q, got %+v", text, hold)
		}
	}
}

// Instance 3 has served for 5 of the required 30 seconds. With only one
// Instance allowed down, Instance 0 must wait and its hold must explain why.
func TestReconcile_RolledComebackHoldSaysProvingNotDown(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	rows[3].RunningRevision = "llama-70b-engine-newtarget"
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, restartedEnginePod(3, now, 5*time.Second, "newtarget"))
	f.plan.MinReadySeconds = 30

	f.pass()

	requireBudgetHoldOnServingInstance(t, f, 0)
	hold := f.lastHold()
	requireHoldNames(t, hold, "Instance 3 on revision llama-70b-engine-newtarget serving, not yet proven (pod ")
	if strings.Contains(hold.Reason, "not serving") {
		t.Fatalf("the hold must not call a serving Instance not serving, got %q", hold.Reason)
	}
}

func TestReconcile_RolledHoldWaitsForPodReady(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pod := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
		}
	}
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, pod)
	rows[3].RunningRevision = f.target.Name
	f.plan.MinReadySeconds = 30

	f.pass()

	requireBudgetHoldOnServingInstance(t, f, 0)
	requireHoldNames(t, f.lastHold(), "Instance 3 on revision "+f.target.Name+" not serving")
}

// Six failed replacements occupy surge slots. A new instance still starting leaves one drain available.
// Cells: instance/Failed/spec.revision/before, instance/Failed/gate.deny[Budget]/before, instance/Ready/gate.deny[Budget]/before
func TestReconcile_KeptFailedReplacementsBesideAStartingScaleUp(t *testing.T) {
	const replicas = 25
	const kept = 6
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	failure := &types.InstanceTermination{Reason: "DeadlineExceeded", Message: "Update/Surge exceeded InstanceReadyTimeout", Time: metav1.NewTime(now.Add(-time.Minute))}
	build := func(t *testing.T, strategy types.UpdateStrategy, scaleUpServes bool) *terminatingSurgeFixture {
		t.Helper()
		var rows []types.InstanceStatus
		var serving []int32
		var extra []*corev1.Pod
		for idx := int32(0); idx < replicas-1; idx++ {
			row := servingRow(idx)
			if idx < kept {
				row.Phase = types.InstancePhaseFailed
				row.TargetRevision = "llama-70b-engine-crashrev"
				row.PodCount = 2
				row.LastFailure = failure
				extra = append(extra, liveEnginePod("llama-70b", "prod", idx, 1, "crashrev", now))
			}
			rows = append(rows, row)
			serving = append(serving, idx)
		}
		if scaleUpServes {
			rows = append(rows, servingRow(replicas-1))
			serving = append(serving, replicas-1)
		} else {
			rows = append(rows, types.InstanceStatus{Index: replicas - 1, Incarnation: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
				Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods", TargetRevision: "llama-70b-engine-crashrev"}})
			extra = append(extra, liveEnginePod("llama-70b", "prod", replicas-1, 0, "crashrev", now.Add(-10*time.Second)))
		}
		f := budgetFixture(t, rows, replicas, serving, extra...)
		f.plan.UpdateStrategy = strategy
		return f
	}
	surge := types.UpdateStrategy{Type: types.UpdateStrategySurgeThenDrain,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(1), MaxUnavailable: intOrStringInt(0)}}
	recreate := types.UpdateStrategy{Type: types.UpdateStrategyRecreatePod,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)}}

	t.Run("the selection reads both terms", func(t *testing.T) {
		f := build(t, surge, false)
		snapshot := workload.NewObservedSnapshot(f.deps, f.in, types.ComponentEngine, f.in.ObservedState.InstanceStatuses)
		d, err := workload.Plan(context.Background(), f.in, f.plan, f.target, snapshot)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		ua := findAction(d, workload.ActionUpdate)
		if ua == nil {
			t.Fatalf("want an update action; actions = %v", actionKinds(d))
		}
		if got := ua.Update.NotServingOutsideRoll; len(got) != 0 {
			t.Fatalf("NotServingOutsideRoll = %v, want none: Instance %d never served and holds no slot", got, replicas-1)
		}
		if got := len(ua.Update.ExtraPodSurge.LiveSlotsByInstance); got != kept {
			t.Fatalf("%d Instances hold a kept replacement as a surge slot, want %d", got, kept)
		}
	})

	t.Run("SurgeThenDrain maxSurge 1 starts one holder of a kept pod", func(t *testing.T) {
		f := build(t, surge, false)

		f.pass()

		var started []int32
		for idx := int32(0); idx < replicas; idx++ {
			row := f.in.ObservedState.Instance(idx)
			if row != nil && row.Phase == types.InstancePhaseUpdating && row.Operation != nil && row.Operation.Step == types.UpdateStepSurge {
				started = append(started, idx)
			}
		}
		if len(started) != 1 || started[0] >= kept {
			t.Fatalf("the fix must start exactly one Instance that keeps a failed replacement, started %v; hold %+v", started, f.holds)
		}
		if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(liveEnginePod("llama-70b", "prod", started[0], 1, "crashrev", now)), &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the start must evict its own kept replacement, got %v", err)
		}
		for idx := int32(kept); idx < replicas-1; idx++ {
			if row := f.in.ObservedState.Instance(idx); row == nil || row.Phase != types.InstancePhaseReady || row.Operation != nil {
				t.Fatalf("Instance %d keeps no failed replacement and must wait, got %+v", idx, row)
			}
		}
		if row := f.in.ObservedState.Instance(replicas - 1); row == nil || row.Phase != types.InstancePhaseCreating {
			t.Fatalf("the starting Instance keeps starting, got %+v", row)
		}
		if got := f.surgePods(); len(got) != 0 {
			t.Fatalf("no surge pod may be created before the eviction is observed, got %v", got)
		}
	})

	t.Run("RecreatePod maxUnavailable 1 starts beside the starting Instance", func(t *testing.T) {
		f := build(t, recreate, false)

		f.pass()

		requireStartAdmitted(t, f, 0)
		for idx := int32(1); idx < replicas-1; idx++ {
			if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation != nil {
				t.Fatalf("one Instance allowed down: Instance %d must wait behind Instance 0, got %+v", idx, row)
			}
		}
	})

	t.Run("RecreatePod maxUnavailable 1 starts once the scale-up serves", func(t *testing.T) {
		f := build(t, recreate, true)

		f.pass()

		requireStartAdmitted(t, f, 0)
	})
}

// TestReconcile_FailedGangSurge_StrategyEditRecreateAnswersToTheBudget:
// two leader+worker gangs serve v1 under SurgeThenDrain with maxSurge 1
// and maxUnavailable 1, and the operator pushes a revision whose pods
// never pass readiness. Gang 0 surges a replacement; gang 1 waits on the
// surge budget. The operator then edits the strategy to RecreatePod: gang
// 1 is the one Instance the unavailability budget lets down, so it is
// drained and rebuilt at once, and its rebuilt set never comes up. The
// ready timeout ends gang 0's surge: the row reads Failed at its Surge
// step with the claim kept and its own members still serving. The pass
// that reads the edit over that row opens a recreate, which drains a
// source that still serves, so it answers to the unavailability budget
// like any drain-first start: while gang 1 is down, gang 0 keeps serving
// and stays Failed on its claim. A corrective push then brings gang 1 up
// on the fix, and only then is gang 0 recreated; at no pass are both gangs
// out of serving.
//
// Cells: instance/Failed/GangSurge/spec.strategy/before, instance/Failed/GangSurgeTarget/spec.strategy/before
func TestReconcile_FailedGangSurge_StrategyEditRecreateAnswersToTheBudget(t *testing.T) {
	const replicas = 2
	none := types.RestartPolicyNone
	h := offTargetCrashHarness(t, true, types.UpdateStrategySurgeThenDrain, 1, 1, none, replicas)
	// The ready timeout is what ends a surge whose replacement never turns
	// Ready.
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	// Version 2: version 1's image behind a readiness check its leader
	// never passes.
	neverReadySpec := h.podSpec(goodImage)
	neverReadySpec.Containers[0].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Path: neverReadyPath, Port: intstr.FromInt32(8080)},
	}}
	revNeverReady := h.ensureRevision(neverReadySpec)
	pushNeverReady := func() {
		h.setTarget(revNeverReady, goodImage)
		h.desired.PodSpec = neverReadySpec
	}
	pushNeverReady()
	if !h.run(10, func() bool { return h.surgeOpen(0) && len(h.podsOf(2)) == 2 }) {
		h.dumpState("surge toward the never-Ready revision")
		t.Fatalf("gang 0 never opened its surge with a replacement at index 2")
	}
	// The edit lands while the surge is in flight. The recreate it opens on
	// gang 1 runs under a longer deadline, so only the surge's ready timeout
	// elapses in the window the test reads.
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	pushNeverReady()
	recreating := func(idx int32) bool {
		s := h.instance(idx)
		return s != nil && s.Phase == types.InstancePhaseUpdating && s.Operation != nil &&
			s.Operation.Type == types.InstanceOperationUpdate && s.Operation.Step == types.UpdateStepDrain
	}
	if !h.run(10, func() bool { return recreating(1) && !h.instanceServes(1) }) {
		h.dumpState("edit to recreate")
		t.Fatalf("gang 1 was not drained by the recreate the edited strategy opens")
	}
	failedOnItsClaim := func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == types.InstancePhaseFailed && s.Operation != nil &&
			s.Operation.Step == types.UpdateStepSurge && s.Operation.SurgeIndex != nil
	}
	oneGangServes := func() {
		if !h.instanceServes(0) && !h.instanceServes(1) {
			h.dumpState("both gangs down")
			t.Fatalf("both gangs are out of serving under an unavailability budget of 1; last hold %+v", h.lastHold())
		}
	}
	if !h.runWithInvariant(20, failedOnItsClaim, oneGangServes) {
		h.dumpState("ready timeout")
		t.Fatalf("the ready timeout never left gang 0 Failed at its Surge step with its claim kept")
	}
	// The passes that read the edit over the Failed source: with gang 1
	// down the recreate waits and gang 0 keeps serving on its claim.
	h.runWithInvariant(4, func() bool { return false }, func() {
		oneGangServes()
		if !failedOnItsClaim() || !h.instanceServes(0) {
			h.dumpState("edit read over the Failed source")
			t.Fatalf("gang 0 left its Failed surge claim while gang 1 was down: %+v", h.instance(0))
		}
	})
	if !recreating(1) {
		t.Fatalf("gang 1's recreate must still be in flight for the reading above to hold, got %+v", h.instance(1))
	}
	// The fix is pushed: gang 1 comes up on it first, and only once it
	// serves does the recreate of gang 0 open, with one gang serving at
	// every pass. The run stops at that start: the wave that then reaps the
	// released replacement index needs the adapter this harness does not
	// wire.
	h.setTarget(h.revFixed, fixedImage)
	gang1ServesTheFix := false
	if !h.runWithInvariant(60, func() bool { return recreating(0) }, func() {
		oneGangServes()
		if s := h.instance(1); s != nil && s.RunningRevision == h.revFixed.Name && h.instanceServes(1) {
			gang1ServesTheFix = true
		}
		if recreating(0) && !gang1ServesTheFix {
			h.dumpState("corrective push")
			t.Fatalf("the recreate of gang 0 opened before gang 1 served the fix")
		}
	}) {
		h.dumpState("corrective push")
		t.Fatalf("the recreate of gang 0 never opened once gang 1 served the fix; last hold %+v", h.lastHold())
	}
}

// TestReconcile_InPlaceRetargetAcrossPairingProtocolsGoesThroughTheGate: a
// prefill patched in place changes its pairing protocol twice, one pass
// apart. The coordination gate admits the first patch (a decoder serves
// the new protocol) and the pod is relabelled onto it; the spec then names
// a third protocol before the promote. The attempt finishes on the
// revision the gate admitted, with the pod still on that protocol, and the
// third protocol is a fresh start the gate is asked about with the
// admitted revision as the one the pod runs; a denial leaves the pod on the
// admitted protocol, an admission moves it on. The gate is never bypassed
// by the retarget: a pod moved straight to the third protocol would serve
// beside no decoder of it.
//
// Cells: instance/Update/InPlace/spec.revision/before, instance/Update/InPlace/spec.revision/boundary@T-inplace-ready
func TestReconcile_InPlaceRetargetAcrossPairingProtocolsGoesThroughTheGate(t *testing.T) {
	scheme := makeScheme(t)
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}}
	revisionOn := func(hash, protocol string) *appsv1.ControllerRevision {
		raw, err := json.Marshal(revision.DataPayload{PodSpec: spec, PairingProtocol: &protocol})
		if err != nil {
			t.Fatalf("marshal revision %s: %v", hash, err)
		}
		cr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-" + hash, Namespace: "prod"}}
		cr.Data.Raw = raw
		return cr
	}
	first, second, third := revisionOn("firsthash", "pair-v1"), revisionOn("secondhash", "pair-v2"), revisionOn("thirdhash", "pair-v3")
	labels := testfixture.PodLabels("llama-70b", types.ComponentEngine, 0, "default", 1, 0)
	labels[query.LabelRevisionHash] = "firsthash"
	labels[query.LabelPairingProtocol] = "pair-v1"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-70b-engine-0-default-0",
			Namespace: "prod",
			Labels:    labels,
		},
		Spec: *spec.DeepCopy(),
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Image: "test:v1", Ready: true}},
		},
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine", Namespace: "prod"},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: first.Name, PodCount: 1, ServingPodCount: 1},
		}},
	}
	live := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithObjects(first, second, third, ir, pod).
		Build()
	deps := types.Deps{Client: live, APIReader: live}
	plan := types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  1,
		Instances: []types.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}},
		},
		InstanceReadyTimeout: 30 * time.Minute,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategyInPlaceIfPossible,
			RollingUpdate: &types.RollingUpdate{MaxUnavailable: intOrStringInt(1)},
		},
	}

	// The gate records the revision each fresh start is consulted with and
	// answers as the decoder side allows: a partner serves the admitted
	// protocol, and none serves the third one until the test says so.
	var consulted []string
	var lastHold *types.RolloutHold
	thirdServedByADecoder := false
	pass := func(target *appsv1.ControllerRevision) {
		t.Helper()
		in := minimalInput(t)
		in.DesiredSpec.PodSpec = spec
		isvc := in.OwnerObject.(*v1beta1.InferenceService)
		current := &v1beta1.InferenceReplica{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(ir), current); err != nil {
			t.Fatalf("get InferenceReplica: %v", err)
		}
		for _, status := range current.Status.InstanceStatuses {
			in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, v1beta1convert.InstanceStatusToWorkload(status))
		}
		in.MutateInstance = roundTripMutateInstance(live, isvc, types.ComponentEngine)
		in.UpdateGate = func(_ int32, fromRevision string, _ types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
			consulted = append(consulted, fromRevision)
			if target == third && !thirdServedByADecoder {
				return false, types.RolloutHoldGatePairing, "no serving decoder runs cohort pair-v3 yet"
			}
			return true, "", ""
		}
		in.RecordRolloutHold = func(hold *types.RolloutHold) { lastHold = hold }
		if _, err := workload.Reconcile(context.Background(), deps, in, plan, target); err != nil {
			t.Fatalf("Reconcile toward %s: %v", target.Name, err)
		}
	}
	podReads := func() (protocol, hash string) {
		t.Helper()
		got := &corev1.Pod{}
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(pod), got); err != nil {
			t.Fatalf("get pod: %v", err)
		}
		return got.Labels[query.LabelPairingProtocol], got.Labels[query.LabelRevisionHash]
	}
	row := func() *v1beta1.OMENativeInstanceStatus {
		t.Helper()
		status := instanceStatusByIndex(live, &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod"}}, v1beta1.EngineComponent, 0)
		if status == nil {
			t.Fatalf("instance 0 status not found")
		}
		return status
	}

	// The first change: the gate admits the patch toward pair-v2 and the pod
	// is relabelled onto it.
	pass(second)
	if !slices.Equal(consulted, []string{first.Name}) {
		t.Fatalf("the first patch is consulted with the revision the pod runs: %v", consulted)
	}
	if protocol, hash := podReads(); protocol != "pair-v2" || hash != "secondhash" {
		t.Fatalf("the admitted patch relabels the pod onto pair-v2: protocol=%q hash=%q", protocol, hash)
	}
	if s := row(); s.Phase != v1beta1.OMENativeInstanceUpdating || s.Operation == nil || s.Operation.TargetRevision != second.Name {
		t.Fatalf("the attempt is open toward the admitted revision: %+v", s)
	}

	// The second change lands before the promote: the attempt finishes on
	// the admitted revision and the pod keeps pair-v2.
	pass(third)
	if protocol, hash := podReads(); protocol != "pair-v2" || hash != "secondhash" {
		t.Fatalf("the pod must keep the protocol the gate admitted it onto until the gate admits the next one: protocol=%q hash=%q", protocol, hash)
	}
	if s := row(); s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != second.Name {
		t.Fatalf("the attempt must promote onto the admitted revision: phase=%s running=%s operation=%+v", s.Phase, s.RunningRevision, s.Operation)
	}
	if len(consulted) != 1 {
		t.Fatalf("finishing the admitted attempt is not a start: consulted %v", consulted)
	}

	// The third protocol is a fresh start: consulted with the admitted
	// revision as the one the pod runs, held while no decoder serves it.
	pass(third)
	if !slices.Equal(consulted, []string{first.Name, second.Name}) {
		t.Fatalf("the start toward pair-v3 is consulted with the admitted revision: %v", consulted)
	}
	if lastHold == nil || lastHold.Gate != types.RolloutHoldGatePairing {
		t.Fatalf("the start toward pair-v3 is held under the Pairing gate: %+v", lastHold)
	}
	if protocol, _ := podReads(); protocol != "pair-v2" {
		t.Fatalf("a held start moves nothing: protocol=%q", protocol)
	}

	// A decoder serves pair-v3: the start is admitted and the pod moves on.
	thirdServedByADecoder = true
	pass(third)
	if protocol, hash := podReads(); protocol != "pair-v3" || hash != "thirdhash" {
		t.Fatalf("the admitted start relabels the pod onto pair-v3: protocol=%q hash=%q", protocol, hash)
	}
	pass(third)
	if s := row(); s.Phase != v1beta1.OMENativeInstanceReady || s.RunningRevision != third.Name {
		t.Fatalf("the Instance promotes onto pair-v3: phase=%s running=%s", s.Phase, s.RunningRevision)
	}
}

// TestReconcile_BudgetTwo_ServingUnprovenStartIsCountedOnce: 4 engines
// serve version 1 under RecreatePod in one rollingUpdate group that allows
// 2 Instances down, the Component's own maxUnavailable 2 as well, restart
// policy None and a 60 s window. The kubelet restarted Instance 0's runner
// and it is Ready again for 5 s, so the group's gate counts Instance 0 as
// down on its own. Version 2 is pushed. The start on Instance 0 opens with
// no consult and charges the gate nothing; the one consult of the pass,
// for Instance 1, carries no start in flight and is admitted beside
// Instance 0, so 2 Instances roll under a budget of 2. Instances 2 and 3
// wait on the Component's budget.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_BudgetTwo_ServingUnprovenStartIsCountedOnce(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	two := intstr.FromInt32(2)
	in, plan, _ := crashLoopRepairFixture(t, 4, &two)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{restartedEnginePod(0, now, 5*time.Second, ""), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(two)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).Build()
	target := updateTarget()
	var consults []int32
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		// The adapter hands the gate one pod list for the whole pass.
		allowed, held, reason := coordination.EvaluateInstanceUpdateGate(ctx, c, isvc, v1beta1.EngineComponent, &index, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight.Surge, inFlight.Unavailable, func() ([]*corev1.Pod, error) { return pods, nil })
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1}) {
		t.Fatalf("starts opened on Instances %v, want [0 1]: the start on Instance 0 must not spend the group budget twice", started)
	}
	if !slices.Equal(consults, []int32{0}) {
		t.Fatalf("gate consults carried in-flight %v, want one consult carrying 0: the start on Instance 0 is not put to the gate and charges it nothing", consults)
	}
}

// With room for two rebuilds, the third request must wait even when the
// group sees the rows written by the first two requests.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_GroupBudget_ThePassOpensItsWholeBudgetOnLiveRows(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	two := intstr.FromInt32(2)
	four := intstr.FromInt32(4)
	in, plan, _ := crashLoopRepairFixture(t, 4, &four)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{servingEnginePod(0), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(two)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).WithStatusSubresource(isvc, replica).Build()
	target := updateTarget()
	var consults []int32
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		// The adapter hands the gate one pod list for the whole pass.
		allowed, held, reason := coordination.EvaluateUpdateGateForPass(ctx, c, isvc, v1beta1.EngineComponent, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight, func() ([]*corev1.Pod, error) { return pods, nil })
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	mirrorPassWritesToReplica(c, &in, store, replica)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1}) {
		t.Fatalf("starts opened on Instances %v, want [0 1]: the pass's own starts must be counted once", started)
	}
	if !slices.Equal(consults, []int32{0, 1, 2, 2}) {
		t.Fatalf("gate consults carried in-flight %v, want [0 1 2 2]: the third consult is the first the budget refuses", consults)
	}
}

// mirrorPassWritesToReplica routes the pass's row writes onto the fake
// replica's rows as well, as the adapter writes them: the group's gate reads
// the replica live, so it sees the rows the pass itself opened.
func mirrorPassWritesToReplica(c client.Client, in *types.ReconcileInput, store *testAtomicMutationStore, replica *v1beta1.InferenceReplica) {
	mirror := func(ctx context.Context, idx int32) error {
		s := store.status(idx)
		if s == nil {
			return nil
		}
		fresh := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(replica), fresh); err != nil {
			return err
		}
		next := v1beta1convert.InstanceStatusFromWorkload(*s)
		for i := range fresh.Status.InstanceStatuses {
			if fresh.Status.InstanceStatuses[i].Index == idx {
				fresh.Status.InstanceStatuses[i] = next
				break
			}
		}
		return c.Status().Update(ctx, fresh)
	}
	mutate := in.MutateInstance
	in.MutateInstance = func(ctx context.Context, idx int32, mutateRow func(*types.InstanceStatus) bool) error {
		if err := mutate(ctx, idx, mutateRow); err != nil {
			return err
		}
		return mirror(ctx, idx)
	}
	apply := in.ApplyInstanceMutations
	in.ApplyInstanceMutations = func(ctx context.Context, muts []types.InstanceMutation) error {
		if err := apply(ctx, muts); err != nil {
			return err
		}
		for _, m := range muts {
			if m.Remove {
				continue
			}
			if err := mirror(ctx, m.Index); err != nil {
				return err
			}
		}
		return nil
	}
}

// One engine is already down. Its rebuild needs no extra slot. With room
// for three outages, two healthy engines can update and the last must wait.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-recreate, instance/Ready/gate.deny[Budget]/before
func TestReconcile_GroupBudget_ACrashLoopingInstanceBesideThePassesStartsSpendsOneSlot(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	three := intstr.FromInt32(3)
	four := intstr.FromInt32(4)
	in, plan, _ := crashLoopRepairFixture(t, 4, &four)
	clk := clocktesting.NewFakeClock(now)
	in.Clock = clk
	plan.MinReadySeconds = 30
	for idx := range in.ObservedState.InstanceStatuses {
		in.ObservedState.InstanceStatuses[idx].ServingPodCount = 1
		in.ObservedState.InstanceStatuses[idx].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	}
	pods := []*corev1.Pod{restartedEnginePod(0, now, 5*time.Second, ""), servingEnginePod(1), servingEnginePod(2), servingEnginePod(3)}
	isvc := rollingGroupISVC(three)
	in.OwnerObject, in.EventTarget = isvc, isvc
	replica := publishedEngineReplica(in, 4, 4)
	replica.Spec.MinReadySeconds = 30
	objects := []client.Object{isvc, replica}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	c := fake.NewClientBuilder().WithScheme(makeScheme(t)).WithObjects(objects...).WithStatusSubresource(isvc, replica).Build()
	target := updateTarget()
	var consults []int32
	var lastReason string
	in.UpdateGate = func(index int32, from string, strategy types.UpdateStrategyType, inFlight types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		consults = append(consults, inFlight.Unavailable)
		allowed, held, reason := coordination.EvaluateUpdateGateForPass(ctx, c, isvc, v1beta1.EngineComponent, from, target, nil,
			coordination.GroupDefaults{ProvingGrace: in.StuckPodGrace}, strategy, inFlight, func() ([]*corev1.Pod, error) { return pods, nil })
		if !allowed {
			lastReason = reason
		}
		return allowed, types.RolloutHoldGate(held), reason
	}
	store := installRepairStore(&in)
	mirrorPassWritesToReplica(c, &in, store, replica)
	deps := types.Deps{Client: c, APIReader: c, Recorder: record.NewFakeRecorder(16), Expectations: types.NewExpectations(), Clock: clk}

	if _, err := workload.Reconcile(ctx, deps, in, plan, target); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var started []int32
	for idx := int32(0); idx < 4; idx++ {
		if s := store.status(idx); s != nil && s.Phase == types.InstancePhaseUpdating {
			started = append(started, idx)
		}
	}
	if !slices.Equal(started, []int32{0, 1, 2}) {
		t.Fatalf("starts opened on Instances %v, want [0 1 2]: Instance 0's start is charged to nothing and the pass opens its budget beside it", started)
	}
	if !slices.Equal(consults, []int32{0, 1, 2}) {
		t.Fatalf("gate consults carried in-flight %v, want [0 1 2]: the start on Instance 0 is not put to the gate", consults)
	}
	const wantHold = "unavailable budget 3 exhausted (current 1, in-flight 2, would become 4)"
	if !strings.Contains(lastReason, wantHold) {
		t.Fatalf("the last engine's start was refused with %q, want it to count Instance 0's own outage once: %q", lastReason, wantHold)
	}
}

// rollingGroupISVC is a service whose one rollingUpdate group holds the
// engine alone, allows no surge and maxUnavailable Instances down, with a
// run open on that plan.
func rollingGroupISVC(maxUnavailable intstr.IntOrString) *v1beta1.InferenceService {
	zero := intstr.FromInt32(0)
	group := v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{MaxSurge: &zero, MaxUnavailable: &maxUnavailable},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"},
		Spec:       v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}},
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "run-1",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: group}}},
	}}
	return isvc
}

// firstBatchDown rolls h to the fixed revision behind a gate that admits
// batch Instances at a time, until the first batch is out of rotation. It
// returns the Instances of that batch.
func firstBatchDown(t *testing.T, h *recoveryHarness, batch int32) []int32 {
	t.Helper()
	h.gate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		if escalation.CurrentUnavailableInFlight(h.irStatuses()) >= batch {
			return false, types.RolloutHoldGateBudget, "the batch is full"
		}
		return true, "", ""
	}
	h.setTarget(h.revFixed, fixedImage)
	if !h.run(20, func() bool { return escalation.CurrentUnavailableInFlight(h.irStatuses()) == batch }) {
		h.dumpState("first batch")
		t.Fatalf("the first batch of %d Instances never went down", batch)
	}
	var down []int32
	for _, row := range h.irStatuses() {
		if row.Phase == types.InstancePhaseUpdating {
			down = append(down, row.Index)
		}
	}
	return down
}

// gateThatAdmitsEveryStart puts a gate in front of h that says yes to every
// start. asks counts the times it is asked, and behind the times it is
// asked while the row of an Instance in down does not name target yet.
func gateThatAdmitsEveryStart(h *recoveryHarness, down []int32, target string) (asks, behind *int) {
	asks, behind = new(int), new(int)
	h.gate = func(int32, string, types.UpdateStrategyType, types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		*asks++
		for _, idx := range down {
			if row := h.instance(idx); row == nil || row.TargetRevision != target {
				*behind++
			}
		}
		return true, "", ""
	}
	return asks, behind
}

// rollStaysOnTheNewTarget fails the test when more Instances are out of
// rotation than the budget allows. It also fails when a pod created since
// movedAt runs another image than the new target's.
func rollStaysOnTheNewTarget(t *testing.T, h *recoveryHarness, replicas, budget int32, movedAt time.Time, image string) {
	t.Helper()
	if out := replicas - h.servingInstances(); out > budget {
		h.dumpState("over the budget")
		t.Fatalf("%d Instances are out of rotation, and the budget is %d", out, budget)
	}
	for _, pod := range h.livePods() {
		if !pod.CreationTimestamp.Time.Before(movedAt) && pod.Spec.Containers[0].Image != image {
			h.dumpState("pod created off the new target")
			t.Fatalf("pod %s was created on %s after the target moved to %s", pod.Name, pod.Spec.Containers[0].Image, image)
		}
	}
}

// TestReconcile_TargetMovesWithABatchDown_NoStartBeyondTheBudget: six
// single-pod Instances roll by recreate, two at a time behind a rollout
// group's gate. Both Instances of the first batch are down when the target
// moves: on to a third revision, or back to the revision the fleet started
// on. The pass that first sees the new target points both Instances at it
// before it asks about any other start. From then on the gate says yes to
// every start, and still no third Instance goes down: the Component's own
// budget counts both as down, whichever revision their rows name. With one
// slot left in that budget a second push asks the gate once, and both rows
// name the new target when it is asked. Every pod created after the move
// runs the new target, and the roll ends on it.
func TestReconcile_TargetMovesWithABatchDown_NoStartBeyondTheBudget(t *testing.T) {
	const replicas, batch = 6, 2
	for _, tc := range []struct {
		name   string
		budget int32
		back   bool
		asks   int
	}{
		{name: "a second push with the budget full", budget: batch},
		{name: "a second push with one slot left", budget: batch + 1, asks: 1},
		{name: "a rollback with the budget full", budget: batch, back: true},
		{name: "a rollback with one slot left", budget: batch + 1, back: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := offTargetCrashHarness(t, false, types.UpdateStrategyRecreatePod, 0, tc.budget, types.RestartPolicyRecreateInstance, replicas)
			down := firstBatchDown(t, h, batch)
			target, image := h.revV1, goodImage
			if tc.back {
				h.setTarget(target, image)
			} else {
				image = correctedImage
				target = h.pushRevision(image)
			}
			movedAt := h.clk.Now()
			asks, behind := gateThatAdmitsEveryStart(h, down, target.Name)
			h.step()
			if *asks != tc.asks || *behind != 0 {
				h.dumpState("the pass that first saw the new target")
				t.Fatalf("the pass that first saw the new target asked the gate %d time(s), want %d, and %d time(s) with the row of a down Instance still on the previous target", *asks, tc.asks, *behind)
			}
			done := func() bool { return h.settledOn(target, replicas) }
			if !h.runWithInvariant(120, done, func() { rollStaysOnTheNewTarget(t, h, replicas, tc.budget, movedAt, image) }) {
				h.dumpState("after the move")
				t.Fatalf("the roll never ended on the new target: it holds on %+v", h.lastHold())
			}
		})
	}
}

func TestReconcile_RestartOfAnEarlierSetKeepsTheServingVersionInTraffic(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	current := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	current.Labels[query.LabelInstanceIncarnation] = "2"
	old := servingEnginePod(3)
	old.Name = query.PodName(old.Labels[constants.InferenceServicePodLabelKey], types.ComponentEngine, 3, "worker", 0)
	old.UID = "old-worker"
	old.Labels[query.LabelRevisionHash] = "priorrev"
	old.Labels[query.LabelInstanceIncarnation] = "1"
	old.Labels[query.LabelRunner] = "worker"
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, old, current)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	f.plan.MinReadySeconds = 30
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	f.in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: f.target.Name, State: types.RetryBlockRetryInProgress, AttemptsStarted: 1}}
	rows[3].Incarnation = 2
	rows[3].RunningRevision = f.target.Name
	rows[3].Phase = types.InstancePhaseRestarting
	rows[3].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	f.plan.Instances[3].Incarnation = 2
	f.pass()
	remaining := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(current), remaining); err != nil || !podreadiness.ReadyAndServing(remaining) {
		t.Fatalf("could not stage a serving target pod after the restart: pod=%s, err=%v", current.Name, err)
	}
	stored := &corev1.Pod{}
	err := f.c.Get(context.Background(), client.ObjectKeyFromObject(old), stored)
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if err == nil && podreadiness.IsServing(stored) {
		t.Fatalf("the old worker did not drain: row=%+v", rows[3])
	}
	hold := f.lastHold()
	requireHoldNames(t, hold, "Instance 3 on revision "+f.target.Name+" serving, not yet proven")
	if strings.Contains(hold.Reason, "took Instance 3 out of traffic") {
		t.Fatalf("the restart removed the old worker, but %s on the target still serves: %s", current.Name, hold.Reason)
	}
}

func TestRestartReportsOnlyItsOwnTrafficChange(t *testing.T) {
	t.Run("restart waits for the Service", func(t *testing.T) { checkRestartAfterUpdateDrain(t, true) })
	t.Run("restart deletes the pod", func(t *testing.T) { checkRestartAfterUpdateDrain(t, false) })
}

func checkRestartAfterUpdateDrain(t *testing.T, keep bool) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pod := restartedEnginePod(0, now, 5*time.Second, "newtarget")
	rows := []types.InstanceStatus{servingRow(0)}
	f := budgetFixture(t, rows, 1, nil, pod)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	rows[0].RunningRevision = f.target.Name
	rows[0].Incarnation = 2
	rows[0].Phase = types.InstancePhaseRestarting
	rows[0].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	f.plan.Instances[0].Incarnation = 2
	if keep {
		name := query.PerRevisionServiceName(f.in.Key.OwnerName, f.plan.Component, pod.Labels[query.LabelRevisionHash])
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: name}}
		if err := f.c.Create(ctx, svc); err != nil {
			t.Fatal(err)
		}
	}
	if err := podreadiness.MarkPodNotServing(ctx, f.c, f.c, pod, podreadiness.WriterUpdateInPlace, "update"); err != nil {
		t.Fatal(err)
	}
	if !podreadiness.ReadyAndServing(pod) {
		t.Fatal("planner did not read a serving pod")
	}
	batch := workloadops.NewRestartBatch(f.deps, f.in)
	_, err := batch.Advance(ctx, f.deps, f.in, f.plan, f.plan.Instances[0], f.target, "", []*corev1.Pod{pod})
	if err != nil {
		t.Fatal(err)
	}
	current := &corev1.Pod{}
	err = f.c.Get(ctx, client.ObjectKeyFromObject(pod), current)
	if keep {
		if err != nil {
			t.Fatal(err)
		}
		key := podreadiness.Message{UserAgent: podreadiness.WriterRestartDrain, Key: "0-2"}
		if !podreadiness.ContainsNotReadyKey(current, key) {
			t.Fatal("restart did not add its own key")
		}
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("wanted the restart to delete the pod, got %v", err)
	}
	if ids := batch.OutOfTraffic(); len(ids) != 0 {
		t.Fatalf("the update had closed the only serving gate before restart wrote its key, but restart reports draining %v", ids)
	}
}

func TestReconcile_RestartReportsHowManyGangPodsItDrained(t *testing.T) {
	for _, tc := range []struct {
		name        string
		updateFirst bool
		note        string
	}{
		{"restart closes both gates", false, "restart took Instance 3 out of traffic"},
		{"update closes the leader's gate first", true, "restart drained 1 of the 2 target pods the roll observed for Instance 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, leader := newGangRestartFixture(t)
			if tc.updateFirst {
				closeLeaderBeforeRestart(f, leader)
			}
			f.pass()
			hold := f.lastHold()
			requireHoldNames(t, hold, "Instance 3 on revision "+f.target.Name+" serving, not yet proven", "25s left", tc.note)
			if tc.updateFirst && strings.Contains(hold.Reason, "restart took Instance 3 out of traffic") {
				t.Fatalf("the leader had already left traffic when the restart drained the worker: %s", hold.Reason)
			}
		})
	}
}

func newGangRestartFixture(t *testing.T) (*terminatingSurgeFixture, *corev1.Pod) {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	leader := restartedEnginePod(3, now, 5*time.Second, "newtarget")
	worker := leader.DeepCopy()
	owner := leader.Labels[constants.InferenceServicePodLabelKey]
	leader.Name = query.PodName(owner, types.ComponentEngine, 3, types.RunnerLeader, 0)
	leader.Labels[query.LabelRunner] = types.RunnerLeader
	worker.Name = query.PodName(owner, types.ComponentEngine, 3, types.RunnerWorker, 0)
	worker.Labels[query.LabelRunner] = types.RunnerWorker
	worker.UID = ktypes.UID(worker.Name)
	rows := []types.InstanceStatus{servingRow(0), servingRow(1), servingRow(2), servingRow(3)}
	f := budgetFixture(t, rows, 4, []int32{0, 1, 2}, leader, worker)
	f.plan.RestartPolicy = types.RestartPolicyRecreateInstance
	f.plan.MinReadySeconds = 30
	f.plan.Instances[3].Runners = []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: 1}}
	f.plan.Instances[3].Incarnation = 2
	f.in.ObservedState.RetryBlocks = []types.RetryBlock{{TargetRevision: f.target.Name, State: types.RetryBlockRetryInProgress, AttemptsStarted: 1}}
	rows[3].PodCount, rows[3].ServingPodCount = 2, 2
	rows[3].ReadySince = &metav1.Time{Time: now.Add(-10 * time.Minute)}
	rows[3].Incarnation = 2
	rows[3].RunningRevision = f.target.Name
	rows[3].Phase = types.InstancePhaseRestarting
	rows[3].Operation = &types.InstanceOperation{Type: types.InstanceOperationRestart}
	return f, leader
}

func closeLeaderBeforeRestart(f *terminatingSurgeFixture, leader *corev1.Pod) {
	closed := false
	f.deps.APIReader = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok && !closed {
				closed = true
				if err := podreadiness.MarkPodNotServing(ctx, c, c, leader, podreadiness.WriterUpdateRecreateDrain, "update"); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

// Replacing a gang that failed before the rollout.

type failedGangBehindAHeldGate struct {
	name     string
	strategy workloadtypes.UpdateStrategyType
	surge    int32
	unavail  int32
	admit    int
	rolling  []int32
}

// Three gangs serve version 1. Gang 0 loses its pods and exhausts its repair retries before the push.
// Its replacement must serve version 2 while the group's gate holds the healthy gangs on version 1.
func TestReconcile_FailedGangBeforeThePush_RollReplacesItWhileTheGateHoldsEveryStart(t *testing.T) {
	for _, tc := range []failedGangBehindAHeldGate{
		{name: "surge, every start held", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 2},
		{name: "surge, beside one admitted start", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 2, admit: 1, rolling: []int32{1}},
		{name: "surge, one slot", strategy: workloadtypes.UpdateStrategySurgeThenDrain, surge: 1, admit: 1},
		{name: "recreate, every start held", strategy: workloadtypes.UpdateStrategyRecreatePod, unavail: 2},
		{name: "recreate, beside one admitted start", strategy: workloadtypes.UpdateStrategyRecreatePod, unavail: 2, admit: 1, rolling: []int32{1}},
	} {
		t.Run(tc.name, func(t *testing.T) { runFailedGangBehindAHeldGate(t, tc) })
	}
}

func runFailedGangBehindAHeldGate(t *testing.T, tc failedGangBehindAHeldGate) {
	t.Helper()
	const replicas, failed = 3, int32(0)
	h := offTargetCrashHarness(t, true, tc.strategy, tc.surge, tc.unavail, workloadtypes.RestartPolicyRecreateInstance, replicas)
	h.retryPolicy = retryLadder(1, time.Minute)
	parkRepair(t, h, "CrashLoopBackOff", true)
	if !h.run(80, func() bool {
		return parkedRepair(h, failed) && h.retryPolicy.Exhausted(h.instance(failed).Operation.RetryCount)
	}) {
		t.Fatal("gang 0 did not exhaust its repair retries")
	}
	if row := h.instance(failed); row.ServingPodCount != 0 || h.instanceServes(failed) {
		t.Fatalf("gang 0 still serves after its last repair failed: %+v", row)
	}
	h.clearWedge()
	h.events = nil
	gate := &heldGate{admit: tc.admit}
	h.gate = gate.answer
	pushedAt := h.clk.Now()
	h.setTarget(h.revFixed, fixedImage)
	if tc.surge == 1 {
		requireFailedGangWaitsForPlan(t, h, failed)
	}
	h.step()
	row := h.instance(failed)
	if row == nil || row.Operation == nil || row.Operation.Type != workloadtypes.InstanceOperationUpdate {
		t.Fatalf("gang 0 did not start its update when the plan allowed it: row %+v, hold %+v", row, h.lastHold())
	}
	if h.verdict != nil {
		t.Fatalf("the pass reported a hold after starting gang 0: %+v", h.verdict)
	}
	for _, idx := range tc.rolling {
		if peer := h.instance(idx); peer == nil || peer.Phase != workloadtypes.InstancePhaseUpdating {
			t.Fatalf("gang %d did not start beside gang 0: %+v", idx, peer)
		}
	}
	replacement := failed
	if tc.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		if row.Operation.SurgeIndex == nil || *row.Operation.SurgeIndex < replicas {
			t.Fatalf("gang 0 has no replacement at a free index: %+v", row.Operation)
		}
		replacement = *row.Operation.SurgeIndex
	}
	checkPass := func() {
		requireHeldGangsUntouched(t, h, failed, tc.rolling)
		requirePodsAfterTheLossRunTheFix(t, h, pushedAt)
		rollStaysWithinBudget(t, h, tc.strategy, tc.surge, tc.unavail)
	}
	checkPass()
	if tc.surge == 1 {
		release := keepTheOpenSurgeUnready(t, h, failed)
		for range budgetWaitPasses {
			h.step()
			checkPass()
		}
		if gate.admit != 1 {
			t.Fatal("a healthy gang reached the group gate while gang 0 held the only surge slot")
		}
		gate.admit = 0
		release()
	}
	serves := func() bool {
		return (replacement == failed || h.instance(failed) == nil) &&
			h.untouchedOn(replacement, h.revFixed) && h.instanceServes(replacement)
	}
	if !h.runWithInvariant(80, serves, checkPass) {
		h.dumpState("group gate closed")
		t.Fatal("the replacement never served version 2 while the group held the healthy gangs")
	}
	gate.open = true
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) }) {
		t.Fatal("the three gangs did not finish the rollout after the group gate opened")
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("the repair restarted during the rollout: %v", h.events)
	}
}

func requireFailedGangWaitsForPlan(t *testing.T, h *recoveryHarness, failed int32) {
	t.Helper()
	consults := 0
	h.planGate = unpinnedPlanGate(&consults)
	h.step()
	hold := h.verdict
	if consults == 0 || hold == nil || hold.Gate != workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan) || !parkedRepair(h, failed) {
		t.Fatalf("expected the rollout plan to hold the failed repair: row %+v, hold %+v", h.instance(failed), hold)
	}
	h.planGate = nil
}

// Rebuilding a gang that lacks a worker.

// TestReconcile_GangShortOfAWorker_RollRebuildsItWhileTheGateHoldsEveryStart:
// three leader+worker gangs roll by recreate with room for two rebuilds at
// a time on the Component's own budget, behind a rollout group's gate that
// holds every fresh start the way the batch step holds a side whose
// peer's first batch has not served. A gang that loses its worker while
// the gate holds is already outside the group's serving count, so the roll
// rebuilds it onto the new revision without asking the gate: alone while
// nothing else moves, and beside the one recreate the gate admitted before
// it closed. The gangs the gate holds stay on version 1 and in rotation,
// no repair is recorded under either restart policy, and the roll finishes
// once the gate opens.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-recreate, instance/Ready/gate.deny[Ratio]/before
func TestReconcile_GangShortOfAWorker_RollRebuildsItWhileTheGateHoldsEveryStart(t *testing.T) {
	const replicas, short = 3, int32(2)
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyRecreateInstance, workloadtypes.RestartPolicyNone} {
		for _, tc := range []struct {
			name    string
			admit   int     // starts the gate admits before it holds every start
			rolling []int32 // the gangs whose recreate is open when the worker is lost
		}{
			{name: "every start held", admit: 0},
			{name: "beside an open recreate", admit: 1, rolling: []int32{0}},
		} {
			t.Run(string(policy)+"/"+tc.name, func(t *testing.T) {
				h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategyRecreatePod, 0, 2, policy, replicas)
				gate := &heldGate{admit: tc.admit}
				h.gate = gate.answer
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				h.step()
				requireHeldBehindTheGate(t, h, tc.rolling)
				breakInstance(t, h, short, true, gangMemberLost)
				requireShortGangRebuiltUnasked(t, h, short, tc.rolling)
				gate.open = true
				if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) }) {
					h.dumpState("after the gate opened")
					t.Fatalf("the roll never finished once the gate admitted the serving gangs")
				}
				if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
					t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
				}
			})
		}
	}
}

// requireShortGangRebuiltUnasked drives the passes after the worker's loss
// until the short gang serves the fixed revision, checking after every
// pass that no repair opened, that every gang the gate holds stays on
// version 1 and in rotation, and that every pod created after the loss
// runs the fix. With a recreate open beside it, the two are in flight at
// once.
func requireShortGangRebuiltUnasked(t *testing.T, h *recoveryHarness, short int32, rolling []int32) {
	t.Helper()
	lostAt := h.clk.Now()
	besideOpen := len(rolling) == 0
	invariant := func() {
		requireHeldGangsUntouched(t, h, short, rolling)
		requirePodsAfterTheLossRunTheFix(t, h, lostAt)
		besideOpen = besideOpen || rebuildOpenBesideAPeer(h, short, rolling)
	}
	done := func() bool { return slices.Contains(h.landedOn(h.revFixed), short) && h.instanceServes(short) }
	if !h.runWithInvariant(60, done, invariant) {
		h.dumpState("after the loss")
		t.Fatalf("the gang short of its worker was never rebuilt onto the fixed revision while the gate holds every start: last hold %+v", h.lastHold())
	}
	if !besideOpen {
		t.Fatalf("the short gang's rebuild never stood beside the open recreate the gate admitted before it closed")
	}
}

// Starting a replacement beside a gang that lacks a worker.

// TestReconcile_GangShortOfAWorker_RollSurgesItWhileTheGateHoldsEveryStart:
// three leader+worker gangs roll under SurgeThenDrain behind a rollout
// group's gate that holds every fresh start the way the batch step holds
// a side whose peer's first batch has not served. A gang that loses its
// worker while the gate holds serves nothing and is already outside the
// group's serving count, so the roll surges its replacement onto the new
// revision without asking the gate: alone while nothing else moves,
// beside the one surge the gate admitted before it closed, and, with the
// Component's own surge budget at one, only once that surge has handed
// over, since the budget still paces it. The gangs the gate holds stay on
// version 1 and in rotation, no repair is recorded under either restart
// policy, and the roll finishes once the gate opens.
//
// Cells: instance/Ready/pod.deleted[source]/boundary@T-ready-surge, instance/Ready/gate.deny[Ratio]/before, instance/Ready/gate.deny[Budget]/before
func TestReconcile_GangShortOfAWorker_RollSurgesItWhileTheGateHoldsEveryStart(t *testing.T) {
	const replicas, short = 3, int32(2)
	for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyRecreateInstance, workloadtypes.RestartPolicyNone} {
		for _, tc := range []struct {
			name    string
			admit   int     // starts the gate admits before it holds every start
			surge   int32   // the Component's own surge budget
			rolling []int32 // the gangs whose surge is open when the worker is lost
		}{
			{name: "every start held", admit: 0, surge: 2},
			{name: "beside an open surge", admit: 1, surge: 2, rolling: []int32{0}},
			{name: "behind the Component's own surge budget", admit: 1, surge: 1, rolling: []int32{0}},
		} {
			t.Run(string(policy)+"/"+tc.name, func(t *testing.T) {
				h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategySurgeThenDrain, tc.surge, 0, policy, replicas)
				gate := &heldGate{admit: tc.admit}
				h.gate = gate.answer
				h.events = nil
				h.setTarget(h.revFixed, fixedImage)
				h.step()
				requireHeldBehindTheGate(t, h, tc.rolling)
				var release func()
				if tc.surge == 1 {
					release = keepTheOpenSurgeUnready(t, h, tc.rolling[0])
				}
				breakInstance(t, h, short, true, gangMemberLost)
				requireShortGangSurgedUnasked(t, h, short, tc.rolling, tc.surge, release)
				gate.open = true
				if !h.run(80, func() bool { return h.settledOn(h.revFixed, replicas) }) {
					h.dumpState("after the gate opened")
					t.Fatalf("the roll never finished once the gate admitted the serving gangs")
				}
				if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
					t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
				}
			})
		}
	}
}

// requireShortGangSurgedUnasked drives the passes after the worker's loss
// until the short gang's replacement serves the fixed revision under its
// own index and the short source is gone, checking after every pass that
// no repair opened, that every gang the gate holds stays on version 1 and
// in rotation, and that every pod created after the loss runs the fix.
// With room for two surges the short gang's surge stands beside the one
// the gate admitted before it closed; with room for one it waits for as
// long as that surge's replacement stays unready, the pass publishing no
// hold while an attempt is in flight, and opens once release lets the
// replacement go ready and the surge hands over. The Component's surge
// budget holds after every pass.
func requireShortGangSurgedUnasked(t *testing.T, h *recoveryHarness, short int32, rolling []int32, surgeBudget int32, release func()) {
	t.Helper()
	lostAt := h.clk.Now()
	replacement := int32(-1)
	budgetOfOne := surgeBudget == 1 && len(rolling) > 0
	besideOpen := budgetOfOne || len(rolling) == 0
	waits := 0
	invariant := func() {
		requireHeldGangsUntouched(t, h, short, rolling)
		requirePodsAfterTheLossRunTheFix(t, h, lostAt)
		rollStaysWithinBudget(t, h, workloadtypes.UpdateStrategySurgeThenDrain, surgeBudget, 0)
		if row := h.instance(short); row != nil && row.Operation != nil && row.Operation.SurgeIndex != nil {
			replacement = *row.Operation.SurgeIndex
		}
		besideOpen = besideOpen || rebuildOpenBesideAPeer(h, short, rolling)
		if budgetOfOne && shortGangWaitsOnTheSurgeBudget(t, h, short, rolling[0]) {
			waits++
			if waits == budgetWaitPasses && release != nil {
				release()
			}
		}
	}
	done := func() bool {
		return replacement >= 0 && h.instance(short) == nil && h.untouchedOn(replacement, h.revFixed) && h.instanceServes(replacement)
	}
	if !h.runWithInvariant(80, done, invariant) {
		h.dumpState("after the loss")
		t.Fatalf("the gang short of its worker was never replaced on the fixed revision while the gate holds every start: last hold %+v", h.lastHold())
	}
	if !besideOpen {
		t.Fatalf("the short gang's surge never stood beside the open surge the gate admitted before it closed")
	}
	if budgetOfOne && waits < budgetWaitPasses {
		t.Fatalf("the short gang waited %d pass(es) on the Component's own surge budget behind the open surge, want %d", waits, budgetWaitPasses)
	}
}

// shortGangWaitsOnTheSurgeBudget reads one pass under a surge budget of
// one and reports whether the surge admitted before the loss is still
// open on its version 1 source while the short gang has no surge of its
// own. A surge of the short gang beside the open one fails the test. Once
// that source is gone its index is free for a later replacement, so the
// source is told apart by the revision it runs.
func shortGangWaitsOnTheSurgeBudget(t *testing.T, h *recoveryHarness, short, open int32) bool {
	t.Helper()
	peer := h.instance(open)
	if peer == nil || peer.Operation == nil || peer.RunningRevision != h.revV1.Name {
		return false
	}
	if row := h.instance(short); row != nil && row.Operation != nil {
		h.dumpState("surge beside the open one")
		t.Fatalf("the short gang's surge opened beside gang %d's while the Component's surge budget is one", open)
	}
	return true
}

// Replacing a pod that never ran on a node that stopped reporting.

// bindNeverVisitedPodsTo binds every pod of the Component the kubelet
// model has not visited yet to node, as the API server and the scheduler
// leave a pod bound to a node whose kubelet never picks it up: created
// now, Pending, scheduled, no container status. It reports the pods bound.
func (h *recoveryHarness) bindNeverVisitedPodsTo(node string) []string {
	h.t.Helper()
	var bound []string
	for _, pod := range h.livePods() {
		if !pod.CreationTimestamp.IsZero() || pod.Spec.NodeName != "" {
			continue
		}
		pod.Spec.NodeName = node
		pod.CreationTimestamp = metav1.NewTime(h.clk.Now())
		if err := h.c.Update(h.ctx, pod); err != nil {
			h.t.Fatalf("bind pod %s to %s: %v", pod.Name, node, err)
		}
		pod.Status.Phase = corev1.PodPending
		setPodScheduled(pod, corev1.ConditionTrue, "", "", h.clk.Now())
		if err := h.c.Status().Update(h.ctx, pod); err != nil {
			h.t.Fatalf("write pod %s pending on %s: %v", pod.Name, node, err)
		}
		bound = append(bound, pod.Name)
	}
	return bound
}

// bindTheNextNewPodsTo runs passes until the Component has pods the
// kubelet model has not visited, binds them to node, and reports them;
// nil when no new pod appears within passes.
func (h *recoveryHarness) bindTheNextNewPodsTo(node string, passes int) []string {
	h.t.Helper()
	for i := 0; i < passes; i++ {
		h.step()
		if bound := h.bindNeverVisitedPodsTo(node); len(bound) > 0 {
			return bound
		}
	}
	return nil
}

// neverRanShape is one attempt kind the test drives: the strategy,
// whether the Instances are gangs, and whether the new pod comes from the
// refill of a lost Instance (the Create pass) instead of a push.
type neverRanShape struct {
	name     string
	strategy workloadtypes.UpdateStrategyType
	gang     bool
	refill   bool
}

// An attempt's new pod is bound to a node whose kubelet stops before the
// pod ever runs: a surge replacement, the rebuilt pod of a recreate, a
// member of a replacement gang, or the pod the Create pass builds for an
// Instance that lost its own. The pod never reports, so nothing on it
// changes. Once the node has been NotReady for the force-delete policy's
// threshold the pass removes the pod, as a repair removes a never-run pod
// of its own set, and the attempt builds it again on a live node; the
// roll, or the refill, finishes there.
//
// Cells: instance/Update/Surge/pod.nodeLost[NodeNotReady]/before, instance/Create/CreatePods/pod.nodeLost[NodeNotReady]/before
func TestUpdate_ANewPodThatNeverRanOnANodeThatStoppedReportingIsBuiltAgainElsewhere(t *testing.T) {
	shapes := []neverRanShape{
		{"surge", workloadtypes.UpdateStrategySurgeThenDrain, false, false},
		{"recreate", workloadtypes.UpdateStrategyRecreatePod, false, false},
		{"gang-surge", workloadtypes.UpdateStrategySurgeThenDrain, true, false},
		{"refill", workloadtypes.UpdateStrategyRecreatePod, false, true},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) { neverRanPodOfALostNodeIsBuiltAgain(t, shape) })
	}
}

// neverRanPodOfALostNodeIsBuiltAgain drives one shape: two Instances
// Ready on v1, the attempt's new pod bound to a node that then stops
// reporting, the pod removed at the policy's threshold, the attempt
// finished on a live node.
func neverRanPodOfALostNodeIsBuiltAgain(t *testing.T, shape neverRanShape) {
	h := newRecoveryHarness(t, shape.gang)
	h.replicas = 2
	h.useRollingBudget(shape.strategy)
	h.forceDelete = &workloadtypes.ForceDeletePolicy{NodeUnreachableThreshold: nodeLossThreshold, OverdueSlack: nodeLossSlack}
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes("node-a", "node-b")
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1 for two Instances")
	}
	want := h.revFixed
	if shape.refill {
		want = h.revV1
		h.losePods(0)
	} else {
		h.setTarget(h.revFixed, fixedImage)
	}

	// The attempt's new pod appears within a few passes; under RecreatePod
	// only after the old pod left.
	lost := "node-lost"
	h.addNodes(lost)
	bound := h.bindTheNextNewPodsTo(lost, 12)
	if len(bound) == 0 {
		h.dumpState("no new pod to bind")
		t.Fatalf("the %s attempt created no new pod within twelve passes", shape.name)
	}
	h.failNode(lost)
	failedAt := h.clk.Now()

	freed := func() bool { return h.sawEvent(workloadtypes.EventReasonPodForceDeleted) }
	if !h.run(20, freed) {
		h.dumpState("never-run pod kept on the lost node")
		t.Fatalf("the new pod %v of the %s attempt, which never ran on %s, was not removed after the node stopped reporting for the policy's threshold", bound, shape.name, lost)
	}
	if elapsed := h.clk.Now().Sub(failedAt); elapsed > nodeLossThreshold+2*recoveryStepFloor {
		t.Fatalf("the never-run pod was removed %v after the node stopped reporting, want within the %v threshold plus two passes", elapsed, nodeLossThreshold)
	}
	if !h.run(40, func() bool { return h.settledOn(want, 2) }) {
		h.dumpState("after the never-run pod was removed")
		t.Fatalf("the %s attempt did not finish on %s after the never-run pod was removed", shape.name, want.Name)
	}
	if on := h.podsOnNode(lost); len(on) != 0 {
		t.Fatalf("%d pod(s) still sit on %s after the roll finished", len(on), lost)
	}
}

// pendingPodOnImage reports a bound Pending pod of image that is not on
// its way out, or nil.
func (h *recoveryHarness) pendingPodOnImage(image string) *corev1.Pod {
	for _, pod := range h.podsOnImage(image) {
		if pod.Spec.NodeName != "" && pod.Status.Phase == corev1.PodPending && pod.DeletionTimestamp == nil {
			return pod
		}
	}
	return nil
}

// podNamed reads the Component's live pod called name, or nil.
func (h *recoveryHarness) podNamed(name string) *corev1.Pod {
	for _, pod := range h.livePods() {
		if pod.Name == name {
			return pod
		}
	}
	return nil
}

// A surge replacement on a node that keeps reporting Ready waits on its
// image for longer than the force-delete threshold plus its slack. A slow
// pull is not a lost node: the pod is never removed, and once the pull
// ends the roll finishes on that same pod.
//
// Cells: instance/Update/Surge/pod.nodeLost[NodeNotReady]/before
func TestUpdate_ANeverRunPodOnANodeThatKeepsReportingIsKeptThroughASlowPull(t *testing.T) {
	h := newRecoveryHarness(t, false)
	h.replicas = 2
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 30 * time.Minute}
	h.forceDelete = &workloadtypes.ForceDeletePolicy{NodeUnreachableThreshold: nodeLossThreshold, OverdueSlack: nodeLossSlack}
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes("node-a", "node-b")
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1 for two Instances")
	}
	h.armWedge("ContainerCreating", false)
	h.setTarget(h.revFixed, fixedImage)
	var pulling *corev1.Pod
	if !h.run(12, func() bool { pulling = h.pendingPodOnImage(fixedImage); return pulling != nil }) {
		h.dumpState("no pulling pod")
		t.Fatalf("the roll created no new pod that waits on its image within twelve passes")
	}
	name, uid, node := pulling.Name, pulling.UID, pulling.Spec.NodeName
	if h.deadNodes[node] {
		t.Fatalf("the pulling pod %s sits on %s, which is not a reporting node", name, node)
	}
	start := h.clk.Now()
	for h.clk.Now().Sub(start) < nodeLossThreshold+nodeLossSlack+2*recoveryStepFloor {
		h.step()
		if h.sawEvent(workloadtypes.EventReasonPodForceDeleted) {
			t.Fatalf("the pod %s, pulling its image on the reporting node %s, was force-deleted %v into the pull: a slow pull read as a lost node", name, node, h.clk.Now().Sub(start))
		}
		if got := h.podNamed(name); got == nil || got.UID != uid {
			t.Fatalf("the pod %s on the reporting node %s was replaced %v into the pull", name, node, h.clk.Now().Sub(start))
		}
	}
	h.clearWedge()
	if !h.run(40, func() bool { return h.settledOn(h.revFixed, 2) }) {
		h.dumpState("after the pull ended")
		t.Fatalf("the roll did not finish after the pull ended")
	}
	if got := h.podNamed(name); got == nil || got.UID != uid {
		t.Fatalf("the roll finished on a different pod than %s, the one that pulled slowly", name)
	}
}

// A serving gang waits for its group to allow an update.

func TestReconcile_ServingGangWaitsForTheGroupAfterAZeroCount(t *testing.T) {
	h := offTargetCrashHarness(t, true, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0, workloadtypes.RestartPolicyNone, 1)
	if err := h.mutateInstance()(h.ctx, 0, func(row *workloadtypes.InstanceStatus) bool {
		row.Phase = workloadtypes.InstancePhaseFailed
		row.ServingPodCount = 0
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if !h.instanceServes(0) {
		t.Fatal("both old pods must be serving when the update arrives")
	}
	h.gate = (&heldGate{}).answer
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	if row := h.instance(0); row.Operation != nil {
		t.Fatalf("OME started %s on an instance whose two pods already serve: %+v", row.Operation.Type, row.Operation)
	}
	if hold := h.lastHold(); hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRatio {
		t.Fatalf("the serving gang must wait for its group: %+v", hold)
	}
}

// Counting unavailable instances during a replacement.

func TestReconcile_EvictedSourceKeepsItsReplacementUntilItReceivesTraffic(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gang     bool
		replicas int32
	}{
		{"four single pods", false, 4},
		{"two gangs", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkEvictedSourceRecovery(t, tc.gang, tc.replicas)
		})
	}
}

func checkEvictedSourceRecovery(t *testing.T, gang bool, replicas int32) {
	t.Helper()
	h := offTargetCrashHarness(t, gang, types.UpdateStrategySurgeThenDrain, 1, 1, types.RestartPolicyNone, replicas)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.setTarget(h.revFixed, fixedImage)
	replacement := waitForSurgePod(t, h)
	h.readinessFails[replacement.UID] = true
	h.losePod(routedPodOnImage(h, 0, goodImage))
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.setTarget(h.revFixed, fixedImage)
	h.step()

	// The kubelet sees a healthy replacement before its Service can send it requests.
	h.routed = false
	delete(h.readinessFails, replacement.UID)
	index := instanceIndexOf(replacement)
	if !h.run(8, func() bool {
		pod := routedPodOnImage(h, index, fixedImage)
		return pod != nil && pod.UID == replacement.UID && podreadiness.ReadyAndServing(pod)
	}) {
		t.Fatal("the original replacement did not become Ready")
	}
	service := query.RoutedServiceForPod(recoveryOwner, h.component, replacement)
	listed, err := drain.IsPodInRotation(t.Context(), h.c, recoveryNS, service, replacement)
	if err != nil || listed {
		t.Fatalf("the replacement must still be waiting for its endpoint, listed=%t err=%v", listed, err)
	}
	for range 2 {
		h.step()
		for i := int32(1); i < h.replicas; i++ {
			if !h.untouchedOn(i, h.revV1) {
				t.Fatalf("instance %d started while the replacement had no endpoint", i)
			}
		}
		if h.hold == nil || h.hold.Gate != types.RolloutHoldGateBudget || !strings.Contains(h.hold.Reason, "Instance 0") {
			t.Fatalf("the outage limit should name instance 0, got %+v", h.hold)
		}
	}
	h.routed = true
	if !h.run(10, func() bool { return !h.untouchedOn(1, h.revV1) }) {
		t.Fatal("the next instance still waits after the Service lists the replacement")
	}
	if pod := routedPodOnImage(h, index, fixedImage); pod == nil || pod.UID != replacement.UID {
		t.Fatal("the rollout discarded the replacement it had already started")
	}
}

func waitForSurgePod(t *testing.T, h *recoveryHarness) *corev1.Pod {
	t.Helper()
	var pod *corev1.Pod
	if !h.run(20, func() bool {
		row := h.instance(0)
		if types.StateOf(row) != types.StateUpdateSurge {
			return false
		}
		index := row.Index
		if row.Operation.SurgeIndex != nil {
			index = *row.Operation.SurgeIndex
		}
		pod = routedPodOnImage(h, index, fixedImage)
		return pod != nil
	}) {
		t.Fatal("instance 0 never started its version 2 replacement")
	}
	return pod
}

func TestReconcile_OneEvictedGangUsesOneOfTwoAllowedOutages(t *testing.T) {
	h := offTargetCrashHarness(t, true, types.UpdateStrategySurgeThenDrain, 1, 2, types.RestartPolicyNone, 4)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.setTarget(h.revFixed, fixedImage)
	replacement := waitForSurgePod(t, h)
	h.readinessFails[replacement.UID] = true
	h.losePod(routedPodOnImage(h, 0, goodImage))
	h.lifecycle.UpdateStrategy.Type = types.UpdateStrategyRecreatePod
	h.setTarget(h.revFixed, fixedImage)
	h.step()
	row := h.instance(1)
	if row == nil || types.StateOf(row) != types.StateUpdateDrain {
		t.Fatalf("the second outage slot should let gang 1 start, got %+v", row)
	}
	if !h.untouchedOn(2, h.revV1) || !h.untouchedOn(3, h.revV1) {
		t.Fatal("the two remaining gangs must keep serving version 1")
	}
}

func TestReconcile_OnlyTheIntendedLiveReplacementCanFreeTheOutageSlot(t *testing.T) {
	for _, tc := range []struct {
		name           string
		onWrongVersion bool
		requireRoute   bool
		omitRevision   bool
		phase          corev1.PodPhase
	}{
		{name: "another version at the replacement name", onWrongVersion: true, phase: corev1.PodRunning},
		{name: "failed replacement with an old Ready condition", phase: corev1.PodFailed},
		{name: "routing Service still being created", requireRoute: true, phase: corev1.PodRunning},
		{name: "replacement missing its routing label", requireRoute: true, omitRevision: true, phase: corev1.PodRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []types.InstanceStatus{servingRow(0), servingRow(1)}
			f := budgetFixture(t, rows, 2, []int32{1})
			f.in.RequireRoutedEndpoint = tc.requireRoute
			now := f.clk.Now()
			rows[0].Phase, rows[0].TargetRevision = types.InstancePhaseUpdating, f.target.Name
			rows[0].Operation = &types.InstanceOperation{
				Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge, ID: "update-0",
				Strategy: types.UpdateStrategySurgeThenDrain, TargetRevision: f.target.Name,
				StartedAt: metav1.NewTime(now), Deadline: metav1.NewTime(now.Add(time.Hour)),
			}
			version := query.RevisionFromName(f.target.Name).Hash()
			if tc.onWrongVersion {
				version = query.RevisionFromName(rows[0].RunningRevision).Hash()
			}
			pod := liveEnginePod(f.in.Key.OwnerName, f.in.Key.Namespace, 0, 1, version, now)
			if tc.omitRevision {
				delete(pod.Labels, query.LabelRevisionHash)
			}
			pod.Status = servingEnginePod(0).Status
			pod.Status.Phase = tc.phase
			if err := f.c.Create(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			f.pass()
			requireBudgetHoldOnServingInstance(t, f, 1)
		})
	}
}

func routedPodOnImage(h *recoveryHarness, index int32, image string) *corev1.Pod {
	for _, pod := range h.podsOfOnImage(index, image) {
		if query.RoutedRunner(pod) {
			return pod
		}
	}
	return nil
}

// While an evicted pod shuts down, its peer can start within the surge budget.
// The lost instance can rebuild once the old pod's name is free.
func TestReconcile_EvictedPromotedPodFreesTheSurgeSlot(t *testing.T) {
	h := offTargetCrashHarness(t, false, types.UpdateStrategySurgeThenDrain, 1, 0, types.RestartPolicyRecreateInstance, 4)
	h.atomicStatus, h.routed = true, true
	h.stepFloor, h.stepCap = 5*time.Second, 5*time.Second
	h.podGrace = 30 * time.Second
	h.setTarget(h.revFixed, fixedImage)
	if !h.run(60, func() bool {
		row := h.instance(0)
		return row.RunningRevision == h.revFixed.Name && row.Phase == types.InstancePhaseReady && row.Operation == nil
	}) {
		h.dumpState("never promoted")
		t.Fatal("instance 0 never reached Ready on version 2")
	}
	pods := h.podsOf(0)
	if len(pods) != 1 {
		t.Fatalf("instance 0 should run one live pod, got %d", len(pods))
	}
	evicted := pods[0]
	h.losePod(evicted)
	h.stillStopping = map[string]int{evicted.Name: 100}
	for range 4 {
		h.step()
		if h.hold != nil && h.hold.Gate == types.RolloutHoldGateBudget && strings.Contains(h.hold.Reason, "surge budget") &&
			strings.Contains(h.hold.Reason, "Instance 0") {
			t.Fatalf("the surge budget must not charge the evicted instance: %s", h.hold.Reason)
		}
	}
	if !h.run(8, func() bool {
		row := h.instance(1)
		return row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate
	}) {
		h.dumpState("peer never surged")
		t.Fatal("instance 1 never opened its surge beside the terminating pod")
	}
	delete(h.stillStopping, evicted.Name)
	if !h.run(80, func() bool { return h.settledOn(h.revFixed, h.replicas) }) {
		h.dumpState("never settled")
		t.Fatal("the roll never finished after the evicted pod was gone")
	}
}

func TestReconcile_ExtraTerminatingPodCountsAgainstSurge(t *testing.T) {
	key := minimalInput(t).Key
	now := time.Now().UTC()
	deadline := now.Add(terminatingSurgeGrace)
	old := terminatingEnginePod(key.OwnerName, key.Namespace, 0, 0, "priorrev", deadline, terminatingSurgeGrace)
	current := terminatingEnginePod(key.OwnerName, key.Namespace, 0, 1, "newtarget", deadline, terminatingSurgeGrace)
	old.Status.Phase = corev1.PodRunning
	current.Status = servingEnginePod(0).Status
	rows := []types.InstanceStatus{servingRow(0), servingRow(1)}
	f := newTerminatingSurgeFixture(t, rows, []int32{0, 1}, []int32{1}, old, current)
	f.clk.SetTime(now)
	rows[0].RunningRevision = f.target.Name
	rows[0].ActiveOrdinal = 1
	rows[0].PodCount = 2
	rows[0].ServingPodCount = 0

	f.pass()
	if pods := f.listedPods(); len(pods) != 3 {
		t.Fatalf("two single-pod instances with room for one extra must list three pods, got %v", pods)
	}
	if row := f.in.ObservedState.Instance(1); row.Operation != nil {
		t.Fatalf("instance 1 started while instance 0 still had an extra pod: %+v", row.Operation)
	}

	f.removePod(old)
	f.pass()
	if row := f.in.ObservedState.Instance(1); row.Operation == nil || row.Operation.Step != types.UpdateStepSurge {
		t.Fatalf("instance 1 must start after the extra pod leaves, got %+v", row.Operation)
	}
}

// Updating every instance when the budget permits it.

// TestRecreateWithTheWholeFleetUnavailable_ReplacesEveryInstanceAtOnce: six
// single-pod Instances serve version 1 under RecreatePod with every Instance
// allowed down at once, the strategy a disruptive canary force projects.
// The operator pushes version 2. Every Instance is replaced at the same time,
// so no pass leaves one waiting on another's budget slot, and the fleet then
// serves version 2 in full.
func TestRecreateWithTheWholeFleetUnavailable_ReplacesEveryInstanceAtOnce(t *testing.T) {
	const replicas = 6
	h := offTargetCrashHarness(t, false, workloadtypes.UpdateStrategyRecreatePod, 0, 1, workloadtypes.RestartPolicyNone, replicas)
	all := intstr.FromString("100%")
	h.lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &all

	replacing := func() int {
		n := 0
		for i := int32(0); i < replicas; i++ {
			row := h.instance(i)
			if row != nil && row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate {
				n++
			}
		}
		return n
	}
	most := 0
	h.setTarget(h.revFixed, fixedImage)
	settled := h.run(60, func() bool {
		most = max(most, replacing())
		return h.settledOn(h.revFixed, replicas)
	})
	if most != replicas {
		h.dumpState("whole fleet")
		t.Fatalf("every Instance must be replaced at once under a 100%% budget, but at most %d of %d were at the same time; last hold %+v", most, replicas, h.lastHold())
	}
	if !settled {
		h.dumpState("whole fleet")
		t.Fatalf("the fleet never settled on version 2")
	}
}

// Resuming gang replacements after a manager restart.

// This file drives the production engine through a manager restart at
// every moment of a gang surge. A gang surge rolls a multi-pod Instance by
// building a whole new gang at a free index, taking the old gang out of
// rotation once the new one serves, deleting it, and promoting the new
// gang once the old gang's pods have left the cluster; its two rows (the
// old gang's, under an Update operation, and the new gang's, Creating
// under its claim) stay open until then. The manager keeps nothing of a
// surge in memory: a restarted manager must pick the pair up from its two
// rows and the pods.
//
// The shared scaleWorld supplies
// one workload.Reconcile loop per Component on the recovery harness, the
// coordination gates wired between the Components, the endpoint model on
// for the gang side, the kubelet termination model holding a deleted pod
// for its grace. The plain roll from version 1 to version 2 is recorded
// tick by tick with the number of apiserver writes the gang side's pass
// made in each. Every probe restores the world before one of those ticks
// and runs that pass as a dying manager: the first k writes land, every
// later call fails, the pass's result reaches no queue, the Components
// after it make no pass. The world then moves without a manager for the
// Lease wait (pods start, serve and finish terminating), a move may land
// with the first pass of the new manager (a member of the new gang lost
// while nobody watched, a pod of another Instance lost, a scale, a push, a
// push back, a partition, a pause), and the roll is played to its end.
// A restart after the pass, between two passes, is the probe with every
// write landed. Both schedulers' timing are configurations: every member
// of a gang placed together, or the workers placed one tick after the
// leader.
//
// At every tick the model checks the scaling model's budgets and that no
// pod set of one name and revision was built twice without the world
// having lost it, no source names a second replacement index, no surge
// index is claimed by two sources, and no old gang is deleted before its
// new gang serves. At every settled end the roll must be complete, or
// held on a spent retry schedule, and rows still open once every pod is
// Ready on the target and none is leaving are a finding of their own.
// OME_GANG_SURGE_RESUME_HUNT=full widens the configurations, the gaps and
// the moves; OME_GANG_SURGE_RESUME_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	resumeHuntFullEnv = "OME_GANG_SURGE_RESUME_HUNT"
	resumeHuntOnlyEnv = "OME_GANG_SURGE_RESUME_HUNT_ONLY"
	// resumeSettleTicks is how many ticks a probe may take after the
	// restart before it is read as never settling.
	resumeSettleTicks = 160
	// resumeTickBudgetBounded and resumeTickBudgetFull bound the ticks one
	// configuration spends; the probes left when a budget is spent are
	// counted as skipped, so a run on a slower machine reads the same
	// first probes. A shape above resumeBudgetPods pods gets the budget
	// scaled down by its pod count, never below resumeTickBudgetLeast: a
	// tick costs about as much as the pods it moves, so every shape spends
	// about the same wall clock.
	resumeTickBudgetBounded = 6000
	resumeTickBudgetFull    = 40000
	resumeBudgetPods        = 16
	resumeTickBudgetLeast   = 4000
	// resumeWorkers is the most configurations explored at once in full
	// mode, to keep the suite's CPU use bounded.
	resumeWorkers = 16
	// resumeAllWrites is the probe whose restart comes after the pass:
	// every write of the pass lands.
	resumeAllWrites = -1
)

// read admits a read until the cut has refused a call.
func (c *passCut) read() error {
	if c.hit {
		return context.Canceled
	}
	return nil
}

// write admits a write while the budget lasts and refuses every call
// after the first refusal.
func (c *passCut) write() error {
	c.writes++
	if c.hit || c.left <= 0 {
		c.hit = true
		return context.Canceled
	}
	c.left--
	return nil
}

func (c *cutClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.cut.read(); err != nil {
		return err
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *cutClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.cut.read(); err != nil {
		return err
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *cutClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c *cutClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func (c *cutClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.Client.Update(ctx, obj, opts...)
}

func (c *cutClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *cutClient) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.Client.DeleteAllOf(ctx, obj, opts...)
}

func (c *cutClient) Status() client.SubResourceWriter {
	return &cutSubResourceWriter{SubResourceWriter: c.Client.Status(), cut: c.cut}
}

func (c *cutClient) SubResource(name string) client.SubResourceClient {
	return &cutSubResourceClient{SubResourceClient: c.Client.SubResource(name), cut: c.cut}
}

// cutSubResourceWriter is the status writer of a dying manager.
type cutSubResourceWriter struct {
	client.SubResourceWriter
	cut *passCut
}

func (c *cutSubResourceWriter) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceWriter.Create(ctx, obj, sub, opts...)
}

func (c *cutSubResourceWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceWriter.Update(ctx, obj, opts...)
}

func (c *cutSubResourceWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// cutSubResourceClient is a sub-resource client of a dying manager.
type cutSubResourceClient struct {
	client.SubResourceClient
	cut *passCut
}

func (c *cutSubResourceClient) Get(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceGetOption) error {
	if err := c.cut.read(); err != nil {
		return err
	}
	return c.SubResourceClient.Get(ctx, obj, sub, opts...)
}

func (c *cutSubResourceClient) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceClient.Create(ctx, obj, sub, opts...)
}

func (c *cutSubResourceClient) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceClient.Update(ctx, obj, opts...)
}

func (c *cutSubResourceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if err := c.cut.write(); err != nil {
		return err
	}
	return c.SubResourceClient.Patch(ctx, obj, patch, opts...)
}

// resumeMoveKind is what lands with the first pass of the new manager.
type resumeMoveKind uint8

const (
	resumeMoveNone              resumeMoveKind = iota
	resumeLoseReplacementMember                // a worker of the open pair's new gang died while no manager watched
	resumeLoseOtherPod                         // a pod of an Instance outside the pair died while no manager watched
	resumeScaleUp                              // the operator asks for one Instance more
	resumeScaleDown                            // the operator asks for one Instance fewer
	resumePushThird                            // the operator pushes a third version
	resumePushBack                             // the operator pushes version 1 back
	resumePartition                            // the operator sets a partition of one
	resumePause                                // the operator pauses for two ticks and resumes
)

var resumeMoveNames = [...]string{"none", "lose-replacement-member", "lose-other-pod", "scale-up", "scale-down", "push-v3", "push-back", "partition", "pause"}

func (k resumeMoveKind) String() string { return resumeMoveNames[k] }

// resumeConfig is one configuration the model explores: the scaling
// model's shape and settings, the scheduler's timing, the old gang's
// termination grace, and whether the push is to an image no pod can pull.
type resumeConfig struct {
	scaleConfig
	// staggered is the default scheduler's timing: the workers of a new
	// gang are placed one tick after its leader. Off, every member is
	// placed together, the gang scheduler's timing.
	staggered bool
	// grace is how long a deleted pod of the old gang stays before it
	// leaves; zero keeps the scaling model's one tick.
	grace time.Duration
	// held pushes an image no pod can pull: every attempt of the surge
	// fails until the retry schedule is spent and the roll holds.
	held bool
}

func (c resumeConfig) String() string {
	parts := []string{c.scaleConfig.String()}
	if c.staggered {
		parts = append(parts, "staggered")
	}
	if c.grace > 0 {
		parts = append(parts, "grace="+c.grace.String())
	}
	if c.held {
		parts = append(parts, "held")
	}
	return strings.Join(parts, "+")
}

// resumeProbe is one restart: the tick of the recorded roll it lands in,
// how many writes of that tick's pass land before the process dies
// (resumeAllWrites for a death after the pass), how many ticks the world
// moves with no manager, and the move that lands at the resume.
type resumeProbe struct {
	tick   int
	writes int
	gap    int
	move   resumeMoveKind
}

func (p resumeProbe) String() string {
	when := fmt.Sprintf("after %d write(s)", p.writes)
	if p.writes == resumeAllWrites {
		when = "after the pass"
	}
	return fmt.Sprintf("restart in tick %d %s, no manager for %d tick(s), then %s", p.tick, when, p.gap, p.move)
}

// rollTick is one tick of the recorded roll: the world before it, the
// writes the gang side's pass made in it, and the rows after it.
type rollTick struct {
	snap      *scaleSnapshot
	writes    int
	rowsAfter int
}

// resumeWorld is the scaling model's world with the gang side under
// study, the probe under play and the readings of this file.
type resumeWorld struct {
	*scaleWorld
	rcfg resumeConfig
	// side is the Component whose passes the restart cuts: the first side,
	// the one whose Instances are gangs under the configuration's strategy.
	side  *scaleSide
	probe resumeProbe
	// setUIDs keeps, per Instance index, pod name and revision, the pod
	// UIDs seen in this probe while the index's row stands; a second UID is
	// a set built twice unless the world lost it. rowsSeen names the
	// indexes whose row the last tick showed: an index whose row left
	// starts over, its names free for the next Instance built there.
	setUIDs  map[int32]map[string]map[ktypes.UID]bool
	rowsSeen map[int32]bool
	// podsRecorded counts every distinct pod the readings recorded in this
	// probe, the ones of rows that left included.
	podsRecorded int
	// worldLost names the pods the probe's own move deleted, and
	// lostInstances the Instances they belonged to: a gang repairs as a
	// unit, so every member of such an Instance may be built again.
	worldLost     map[string]bool
	lostInstances map[int32]bool
	// replacementOf keeps, per source index, the surge index and revision
	// its open pair names; a second index for the same revision while the
	// claim stands is a second replacement, while a new revision is the
	// operator's push, and a claim the source dropped (the pair ended, or
	// reset for a new attempt) is closed.
	replacementOf map[int32]replacementClaim
	// lastClaim keeps the last claim each source named in this probe,
	// closed or not, for the tests that ask which index a pair took.
	lastClaim map[int32]replacementClaim
	// replacementLost says the probe's move took a member of the open
	// pair's new gang, so a rebuild of that gang is the world's doing.
	replacementLost bool
	// scaledDown says the probe's move asked for fewer Instances, so a
	// Delete operation is the operator's doing.
	scaledDown bool
	// basePods is how many pods the probe found when it started; the
	// pods it created are the ones seen since.
	basePods int
	// probes, skipped and rticks count the configuration's work.
	probes, skipped, rticks int
}

func newResumeWorld(t *testing.T, cfg resumeConfig) *resumeWorld {
	t.Helper()
	w := &resumeWorld{scaleWorld: newScaleWorld(t, cfg.scaleConfig), rcfg: cfg}
	w.side = w.prefill()
	for _, s := range w.sides {
		if cfg.grace > 0 {
			s.h.podGrace = cfg.grace
		}
	}
	w.side.h.routed = true
	w.moreChecks = w.observe
	w.tickBudget = resumeTickBudget(os.Getenv(resumeHuntFullEnv) == "full", cfg)
	w.resetReadings()
	return w
}

// resumeTickBudget is the tick budget of one configuration: the mode's,
// scaled down by the pod count of a shape above resumeBudgetPods pods.
func resumeTickBudget(full bool, cfg resumeConfig) int {
	budget := resumeTickBudgetBounded
	if full {
		budget = resumeTickBudgetFull
	}
	pods := int((cfg.shape.prefill + cfg.shape.decode) * cfg.shape.pods)
	if cfg.settings.router {
		pods += 2
	}
	if pods > resumeBudgetPods {
		budget = budget * resumeBudgetPods / pods
	}
	return max(budget, resumeTickBudgetLeast)
}

// resetReadings clears what the readings remember across a probe.
func (w *resumeWorld) resetReadings() {
	w.setUIDs = map[int32]map[string]map[ktypes.UID]bool{}
	w.rowsSeen = map[int32]bool{}
	w.worldLost = map[string]bool{}
	w.lostInstances = map[int32]bool{}
	w.replacementOf = map[int32]replacementClaim{}
	w.lastClaim = map[int32]replacementClaim{}
	w.replacementLost = false
	w.podsRecorded = 0
	w.scaledDown = false
	w.basePods = 0
}

// replacementClaim is what a source's open pair named: the index of its
// replacement and the revision the pair is held to.
type replacementClaim struct {
	index    int32
	revision string
}

// podsSeen is how many distinct pods the readings have seen in this
// probe, by name and UID.
func (w *resumeWorld) podsSeen() int { return w.podsRecorded }

// podsCreated is how many pods the engine created since the probe began.
func (w *resumeWorld) podsCreated() int {
	return w.podsSeen() - w.basePods
}

// staggerHook is the default scheduler's timing: a worker the kubelet has
// not seen yet is refused by the scheduler model for one tick, and a
// worker it refused once is placed on the next. The leader is placed at
// once, so the gang's members come up one tick apart.
func (w *resumeWorld) staggerHook() {
	if !w.rcfg.staggered {
		return
	}
	staggerWorkerPlacement(w.scaleWorld)
}

// tick runs the scaling model's tick behind the scheduler timing hook.
func (w *resumeWorld) tick() string {
	w.staggerHook()
	key := w.scaleWorld.tick()
	w.rticks++
	return key
}

// playOut ticks until the world has settled or the bound is reached, on
// this file's tick.
func (w *resumeWorld) playOut(maxTicks int) bool {
	w.t.Helper()
	settling := w.startSettling()
	for i := 0; i < maxTicks; i++ {
		if settling.observe(w.scaleWorld, w.tick()) {
			return true
		}
	}
	return false
}

// endTick is the clock, the state key and the checks every tick of this
// file ends with, the way the scaling model's tick ends.
func (w *resumeWorld) endTick() {
	w.clk.Step(scaleRollLeastStep)
	w.ticks++
	w.rticks++
	w.seen[w.key()] = struct{}{}
	w.check()
}

// restartTick is the tick the manager dies in: the service pass runs, the
// gang side's pass lands the probe's writes and dies (every write when
// the restart comes after the pass), the sides after it make no pass, and
// the world moves on.
func (w *resumeWorld) restartTick(writes int) {
	w.t.Helper()
	w.staggerHook()
	w.servicePass()
	cut := &passCut{left: writes}
	if writes == resumeAllWrites {
		cut.left = 1 << 30
	}
	w.side.h.cut = cut
	_, err := w.side.h.pass()
	w.side.h.cut = nil
	w.passes++
	if err != nil {
		w.note("error", "%s: Reconcile returned an error: %v", w.side.comp, err)
	}
	w.endTick()
}

// gapTick is a tick with no manager: the kubelets and the endpoint
// controller move, the clock moves, no pass runs.
func (w *resumeWorld) gapTick() {
	w.t.Helper()
	w.staggerHook()
	for _, s := range w.sides {
		s.h.kubelet()
		if s.h.routed {
			s.h.endpointController()
		}
	}
	w.endTick()
}

// openPair is the gang side's open pair as the rows read now: the source
// row and the index its replacement is built under.
func (w *resumeWorld) openPair() (source *workloadtypes.InstanceStatus, surgeIdx int32, ok bool) {
	rows := w.rows(w.side)
	for i := range rows {
		r := &rows[i]
		if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate && r.Operation.SurgeIndex != nil {
			return r, *r.Operation.SurgeIndex, true
		}
	}
	return nil, 0, false
}

// losePod deletes one pod as the world's own hand and remembers it, so a
// rebuild of that pod reads as the world's doing.
func (w *resumeWorld) losePod(pod *corev1.Pod) {
	w.t.Helper()
	w.worldLost[pod.Name] = true
	if idx, ok := query.InstanceIdxFromLabels(pod); ok {
		w.lostInstances[idx] = true
		w.markFaulted(w.side, idx)
	}
	if err := w.side.h.c.Delete(w.ctx, pod); err != nil {
		w.t.Fatalf("delete pod %s: %v", pod.Name, err)
	}
}

// applyMove lands the probe's move at the resume. A move the state cannot
// take (no pair open to lose a member of, no Instance outside the pair,
// one Instance to scale down) lands nothing and says so in the path.
func (w *resumeWorld) applyMove(kind resumeMoveKind) {
	w.t.Helper()
	s := w.side
	switch kind {
	case resumeMoveNone:
		return
	case resumeLoseReplacementMember:
		_, surgeIdx, ok := w.openPair()
		if !ok {
			w.path = append(w.path, "no pair open to lose a member of")
			return
		}
		pods := s.h.podsOf(surgeIdx)
		if len(pods) == 0 {
			w.path = append(w.path, "the new gang has no pod to lose")
			return
		}
		w.replacementLost = true
		w.losePod(pods[len(pods)-1])
	case resumeLoseOtherPod:
		source, surgeIdx, open := w.openPair()
		for _, r := range w.rows(s) {
			if open && (r.Index == source.Index || r.Index == surgeIdx) {
				continue
			}
			if pods := s.h.podsOf(r.Index); len(pods) > 0 {
				w.losePod(pods[0])
				return
			}
		}
		w.path = append(w.path, "no pod outside the pair to lose")
	case resumeScaleUp:
		w.setReplicas(s, s.h.replicas+1)
	case resumeScaleDown:
		if s.h.replicas <= 1 {
			w.path = append(w.path, "one Instance cannot scale down")
			return
		}
		w.scaledDown = true
		w.setReplicas(s, s.h.replicas-1)
	case resumePushThird:
		w.push(scaleRollThirdImage)
	case resumePushBack:
		w.push(goodImage)
	case resumePartition:
		w.setPartition(s, 1)
	case resumePause:
		w.setPaused(true)
		w.tick()
		w.tick()
		w.setPaused(false)
	}
}

// recordRoll plays the roll from idle and keeps, per tick, the world
// before it, the writes the gang side's pass made in it and the rows
// after it. The roll's own end is classified like any run.
func (w *resumeWorld) recordRoll(maxTicks int) []rollTick {
	w.t.Helper()
	if w.rcfg.held {
		w.pushHeld()
	} else {
		w.push(fixedImage)
	}
	var ticks []rollTick
	settling := w.startSettling()
	settled := false
	for i := 0; i < maxTicks && !settled; i++ {
		snap := w.snapshot()
		count := &passCut{left: 1 << 30}
		w.side.h.cut = count
		key := w.tick()
		w.side.h.cut = nil
		ticks = append(ticks, rollTick{snap: snap, writes: count.writes, rowsAfter: len(w.rows(w.side))})
		settled = settling.observe(w.scaleWorld, key)
	}
	w.path = append(w.path, "plain roll")
	w.classifyEnd(settled)
	return ticks
}

// play runs one probe from the recorded tick it names and classifies the
// end.
func (w *resumeWorld) play(ticks []rollTick, p resumeProbe, maxTicks int) {
	w.t.Helper()
	w.restore(ticks[p.tick].snap)
	w.side.h.recorder = record.NewFakeRecorder(8192)
	w.probe = p
	w.resetReadings()
	w.observe()
	w.basePods = w.podsSeen()
	w.path = append(w.path, p.String())
	w.probes++
	w.restartTick(p.writes)
	for i := 0; i < p.gap; i++ {
		w.gapTick()
	}
	w.applyMove(p.move)
	settled := w.playOut(maxTicks)
	w.readEnd(settled)
	w.classifyEnd(settled)
}

// observe runs after every tick's checks: the pod sets built, the pairs'
// claims and the order of the old gang's deletion against the new gang's
// readiness, on the gang side.
func (w *resumeWorld) observe() {
	s := w.side
	rows := w.rows(s)
	w.forgetLeftRows(rows)
	pods := w.pods(s)
	w.readSets(pods)
	for k, sources := range w.readClaims(rows, pods) {
		if len(sources) > 1 {
			w.note("surge-index-claimed-twice", "Instances %v name index %d as their replacement at once: %s", sources, k, w.picture())
		}
	}
	if w.scaledDown {
		return
	}
	for _, r := range rows {
		if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationDelete {
			w.note("instance-deleted-with-no-scale-down", "Instance %d is being deleted while the spec never asked for fewer Instances: %s", r.Index, w.picture())
		}
	}
}

// readSets records every pod by Instance index, name, revision and UID
// and reads a set built twice: a second UID for one name and revision
// with no loss in the world. A pod on its way out is not a build.
func (w *resumeWorld) readSets(pods []*corev1.Pod) {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		idx, _ := query.InstanceIdxFromLabels(pod)
		sets := w.setUIDs[idx]
		if sets == nil {
			sets = map[string]map[ktypes.UID]bool{}
			w.setUIDs[idx] = sets
		}
		key := pod.Name + "@" + pod.Labels[query.LabelRevisionHash]
		uids := sets[key]
		if uids == nil {
			uids = map[ktypes.UID]bool{}
			sets[key] = uids
		}
		if uids[pod.UID] {
			continue
		}
		if len(uids) > 0 && !w.lostInstances[idx] && pod.Spec.Containers[0].Image != badImage {
			w.note("set-built-twice", "%s was built again on the same revision with no loss in the world (UIDs %d): %s", pod.Name, len(uids)+1, w.picture())
		}
		uids[pod.UID] = true
		w.podsRecorded++
	}
}

// readClaims reads the pairs' claims: the sources naming each index, a
// source naming a second index for the same revision while its claim
// stands, and the order of each old gang's deletion. A claim a source no
// longer carries is closed.
func (w *resumeWorld) readClaims(rows []workloadtypes.InstanceStatus, pods []*corev1.Pod) map[int32][]int32 {
	claims := map[int32][]int32{}
	claiming := map[int32]bool{}
	for _, r := range rows {
		if r.Operation == nil || r.Operation.Type != workloadtypes.InstanceOperationUpdate || r.Operation.SurgeIndex == nil {
			continue
		}
		claiming[r.Index] = true
		k := *r.Operation.SurgeIndex
		claims[k] = append(claims[k], r.Index)
		claim := replacementClaim{index: k, revision: r.Operation.TargetRevision}
		if prev, seen := w.replacementOf[r.Index]; seen && prev.index != k && prev.revision == claim.revision && !w.replacementLost {
			w.note("second-replacement", "Instance %d named replacement index %d after %d toward the same revision with no loss of the first: %s", r.Index, k, prev.index, w.picture())
		}
		w.replacementOf[r.Index] = claim
		w.lastClaim[r.Index] = claim
		w.readDrainOrder(r.Index, k, pods)
	}
	for src := range w.replacementOf {
		if !claiming[src] {
			delete(w.replacementOf, src)
		}
	}
	return claims
}

// forgetLeftRows drops what the readings keep for an index whose row left
// the status since the last tick: the pod names of the index are free for
// the next Instance built there, and a claim the row held is closed.
func (w *resumeWorld) forgetLeftRows(rows []workloadtypes.InstanceStatus) {
	present := make(map[int32]bool, len(rows))
	for _, r := range rows {
		present[r.Index] = true
	}
	for idx := range w.rowsSeen {
		if present[idx] {
			continue
		}
		delete(w.rowsSeen, idx)
		delete(w.setUIDs, idx)
		delete(w.replacementOf, idx)
	}
	for idx := range present {
		w.rowsSeen[idx] = true
	}
}

// readDrainOrder holds the surge's order: an old gang's pod deleted by the
// engine while its new gang is short of a Ready member is a drain ahead
// of the replacement, unless the world took the member.
func (w *resumeWorld) readDrainOrder(sourceIdx, surgeIdx int32, pods []*corev1.Pod) {
	if w.replacementLost {
		return
	}
	deleting := false
	ready := 0
	for _, pod := range pods {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			continue
		}
		switch idx {
		case sourceIdx:
			if pod.DeletionTimestamp != nil && !w.lostInstances[sourceIdx] {
				deleting = true
			}
		case surgeIdx:
			if podConditionTrue(pod, corev1.PodReady) && pod.DeletionTimestamp == nil {
				ready++
			}
		}
	}
	if deleting && int32(ready) < w.podsPerInstance(w.side) {
		w.note("old-gang-deleted-before-the-new-gang-served", "Instance %d's old gang is being deleted while its new gang at %d has %d of %d members Ready: %s",
			sourceIdx, surgeIdx, ready, w.podsPerInstance(w.side), w.picture())
	}
}

// podsConverged reports every pod of the side Ready on the target with
// none leaving, and every Instance the spec asks for with a pod set.
func (w *resumeWorld) podsConverged(s *scaleSide) bool {
	byIndex := w.livePodsByIndex(s)
	if int32(len(byIndex)) != s.h.replicas {
		return false
	}
	target := query.RevisionFromName(s.h.target.Name).Hash()
	for _, pod := range w.pods(s) {
		if pod.DeletionTimestamp != nil || !podConditionTrue(pod, corev1.PodReady) || pod.Labels[query.LabelRevisionHash] != target {
			return false
		}
	}
	return true
}

// readEnd runs at a settled end before the scaling model classifies it:
// rows still open once every pod of the side is Ready on the target and
// none is leaving is the expected reading.
func (w *resumeWorld) readEnd(settled bool) {
	if !settled || w.complete() || w.side.paused || w.side.partition > 0 {
		return
	}
	if w.podsConverged(w.side) {
		w.note("rows-open-after-the-pods-converged", "every pod of %s is Ready on the target and none is leaving, yet the rows read: %s", w.side.comp, w.picture())
	}
}

// resumeConfigs lists the configurations: the reference shape (two gangs of
// two beside two routers under SurgeThenDrain) under both schedulers'
// timing and a long termination grace, gangs of three, a double surge, a
// prefill/decode pair of gangs with a router, and gangs under RecreatePod;
// full mode adds the reference shapes, the held roll, a canary, a
// partition and a ratio rule.
func resumeConfigs(full bool) []resumeConfig {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	recreate := workloadtypes.UpdateStrategyRecreatePod
	engine := func(n, pods int32, settings scaleSettings) scaleConfig {
		settings.prefill = surge
		return scaleConfig{shape: scaleShape{n, 0, pods}, settings: settings}
	}
	pair := func(prefill, decode, pods int32, settings scaleSettings) scaleConfig {
		settings.prefill, settings.decode = surge, surge
		return scaleConfig{shape: scaleShape{prefill, decode, pods}, settings: settings}
	}
	configs := []resumeConfig{
		{scaleConfig: engine(2, 2, scaleSettings{router: true})},
		{scaleConfig: engine(2, 2, scaleSettings{router: true}), staggered: true},
		{scaleConfig: engine(2, 2, scaleSettings{router: true}), grace: 2 * time.Minute},
		{scaleConfig: engine(3, 3, scaleSettings{})},
		{scaleConfig: engine(4, 2, scaleSettings{budget: "50%"}), staggered: true},
		{scaleConfig: pair(2, 2, 2, scaleSettings{router: true})},
		{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 4}, settings: scaleSettings{prefill: recreate}}},
	}
	if !full {
		return configs
	}
	configs = append(configs,
		resumeConfig{scaleConfig: engine(2, 2, scaleSettings{router: true}), held: true},
		resumeConfig{scaleConfig: engine(3, 3, scaleSettings{}), staggered: true, grace: 2 * time.Minute},
		resumeConfig{scaleConfig: engine(4, 2, scaleSettings{budget: "50%"})},
		resumeConfig{scaleConfig: engine(8, 2, scaleSettings{budget: "25%"}), staggered: true},
		resumeConfig{scaleConfig: engine(4, 8, scaleSettings{})},
		resumeConfig{scaleConfig: engine(12, 2, scaleSettings{partition: 2})},
		resumeConfig{scaleConfig: pair(4, 4, 2, scaleSettings{canary: true})},
		resumeConfig{scaleConfig: pair(4, 4, 2, scaleSettings{router: true}), staggered: true},
		resumeConfig{scaleConfig: pair(12, 8, 2, scaleSettings{router: true})},
		resumeConfig{scaleConfig: pair(12, 4, 8, scaleSettings{})},
		resumeConfig{scaleConfig: pair(15, 15, 2, scaleSettings{maintainRatio: true, keepRatio: true})},
		resumeConfig{scaleConfig: pair(16, 8, 4, scaleSettings{router: true}), staggered: true},
		resumeConfig{scaleConfig: pair(20, 10, 2, scaleSettings{maintainRatio: true})},
		resumeConfig{scaleConfig: pair(24, 8, 2, scaleSettings{})},
		resumeConfig{scaleConfig: pair(30, 10, 2, scaleSettings{router: true})},
		resumeConfig{scaleConfig: scaleConfig{shape: scaleShape{4, 0, 4}, settings: scaleSettings{prefill: recreate}}, staggered: true},
	)
	return configs
}

// probeOrder lists the recorded ticks from both ends inward, so a tick
// budget that runs out still leaves the first surge and the roll's end
// probed.
func probeOrder(n int) []int {
	order := make([]int, 0, n)
	for lo, hi := 0, n-1; lo <= hi; lo, hi = lo+1, hi-1 {
		order = append(order, lo)
		if hi != lo {
			order = append(order, hi)
		}
	}
	return order
}

// probesOf lists the probes for one recorded tick: a death after every
// write of its pass and after the pass, each with the Lease wait of one
// tick and no move; in full mode every move lands behind each death, and
// a death with no Lease wait and with a wait of two ticks is tried too.
// In bounded mode the moves land behind the death after the pass.
func probesOf(tick int, rt rollTick, full bool) []resumeProbe {
	cuts := make([]int, 0, rt.writes+1)
	for k := 0; k < rt.writes; k++ {
		cuts = append(cuts, k)
	}
	cuts = append(cuts, resumeAllWrites)
	moves := []resumeMoveKind{resumeLoseReplacementMember, resumeLoseOtherPod, resumeScaleUp, resumePushThird}
	if full {
		moves = []resumeMoveKind{resumeLoseReplacementMember, resumeLoseOtherPod, resumeScaleUp, resumeScaleDown, resumePushThird, resumePushBack, resumePartition, resumePause}
	}
	var probes []resumeProbe
	for _, k := range cuts {
		probes = append(probes, resumeProbe{tick: tick, writes: k, gap: 1, move: resumeMoveNone})
		if full {
			probes = append(probes, resumeProbe{tick: tick, writes: k, gap: 0, move: resumeMoveNone},
				resumeProbe{tick: tick, writes: k, gap: 2, move: resumeMoveNone})
		}
		if full || k == resumeAllWrites {
			for _, mv := range moves {
				probes = append(probes, resumeProbe{tick: tick, writes: k, gap: 1, move: mv})
			}
		}
	}
	return probes
}

// explore runs one configuration: the roll recorded tick by tick, then
// every probe from every recorded tick, inside the tick budget.
func (w *resumeWorld) explore(full bool) {
	w.t.Helper()
	w.reachIdle()
	ticks := w.recordRoll(resumeSettleTicks)
	for _, ti := range probeOrder(len(ticks)) {
		for _, p := range probesOf(ti, ticks[ti], full) {
			if w.ticks >= w.budget(full) {
				w.skipped++
				continue
			}
			w.play(ticks, p, resumeSettleTicks)
		}
	}
}

// resumeExpectedClasses are the ends a probe may reach by design.
var resumeExpectedClasses = map[string]bool{"held": true, "ends-paused": true}

// knownResumeClasses are the findings of this model held by a lock test
// until the behaviour changes.
var knownResumeClasses = map[string]string{
	"scale-up-not-built-at-once":          "a scale-up is built within the three checks of the scale-up rule but on two paths. Held: while the push's revision has an attempt in progress or waits in its retry backoff, the retry record admits one attempt toward its revision at a time, so the scale-up's Instance is built when the next attempt opens (the scaling model reads a spent schedule as held-with-the-scale-incomplete). Resumed: when the restart cut a pair between the promote and the remove, the first passes go to the leftover row's removal, and a fresh Instance the plan placed on the index the next pair claims is built on the pass after, at the next free index: one pass past the window, and the roll ends complete",
	"set-built-twice":                     "a manager that dies after the first write of the pass that opens an in-place recreate (the row written as Update/Drain toward the pushed revision, before any pod is deleted), followed by a push back to the revision the pods run: the next manager restarts the drain toward the returned revision, as the recreate rule decides for any new target during the drain (the live pods read as rendered from the retired target), and rebuilds the Instance on the revision it already runs; held by TestGangSurgeResume_APushBackAfterTheRecreatesFirstWriteRebuildsTheRunningRevision",
	"instance-deleted-with-no-scale-down": "a manager that dies between the two writes that end a pair (the new gang promoted, the old gang's row not yet removed) leaves a row the next plan counts as a third Instance: the scale-down wave removes the podless old row under a Delete operation before the update pass reaches the pair, so the roll finishes without the surge's completion event and the status shows an Instance deleted that nobody scaled down (held by TestGangSurgeResume_ADeathBetweenThePromoteAndTheRemoveEndsThePairAsAScaleDown)",
}

// resumeKnownClasses are the scaling and move models' known classes and
// this file's.
func resumeKnownClasses() map[string]string {
	out := scaleKnownClasses()
	for class, text := range knownResumeClasses {
		out[class] = text
	}
	return out
}

type resumeResult struct {
	cfg                                    resumeConfig
	states, ticks, passes, probes, skipped int
	counts                                 map[string]int
	findings                               map[string]scaleFinding
	took                                   time.Duration
}

type resumeExample struct {
	cfg     resumeConfig
	finding scaleFinding
}

// resumeExplore runs the model over the configurations keep admits, a
// bounded number at a time in parallel, and reports every class, failing
// on the classes that are neither expected nor known.
func resumeExplore(t *testing.T, keep func(resumeConfig) bool) {
	t.Helper()
	full := os.Getenv(resumeHuntFullEnv) == "full"
	only := os.Getenv(resumeHuntOnlyEnv)
	workers := 8
	if full {
		workers = resumeWorkers
	}
	start := time.Now()
	var configs []resumeConfig
	for _, cfg := range resumeConfigs(full) {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			configs = append(configs, cfg)
		}
	}
	results := make([]resumeResult, len(configs))
	admission := make(chan struct{}, workers)
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				admission <- struct{}{}
				defer func() { <-admission }()
				began := time.Now()
				w := newResumeWorld(t, cfg)
				w.explore(full)
				results[i] = resumeResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, probes: w.probes, skipped: w.skipped,
					counts: w.counts, findings: w.findings, took: time.Since(began)}
			})
		}
	})
	known := resumeKnownClasses()
	totals := map[string]int{}
	examples := map[string][]resumeExample{}
	configurations := map[string]int{}
	var states, ticks, passes, probes, skipped int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		passes += res.passes
		probes += res.probes
		skipped += res.skipped
		var parts []string
		for class, c := range res.counts {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d probes (%d skipped past the tick budget), %s: %s", n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 6 {
				examples[class] = append(examples[class], resumeExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d probes (%d skipped past the tick budget), %s", len(configs), states, ticks, passes, probes, skipped, time.Since(start).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals[class], configurations[class])
		if resumeExpectedClasses[class] {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		switch {
		case known[class] != "":
			t.Logf("  known: %s", known[class])
		default:
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// TestGangSurgeResume_EveryRestartLeavesTheRollFinished explores every
// configuration: a manager that dies after any write of any pass of a
// gang surge, with the world moving while no manager runs and a move
// landing with the first pass of the new one, leaves the roll finished
// with every pod set built once, or held on a spent retry schedule.
func TestGangSurgeResume_EveryRestartLeavesTheRollFinished(t *testing.T) {
	resumeExplore(t, func(resumeConfig) bool { return true })
}

// TestGangSurgeResume_TheRowsStayOpenWhileTheOldGangLeavesAndCloseAfter
// holds a picture that once read as a fault. Two gangs of two
// beside two routers under SurgeThenDrain; the manager dies in the first
// pass of the roll before its first write; the old gangs take two minutes
// to leave once deleted. While the second old gang's pods are being
// deleted, its row reads Updating under its Update operation and the new
// gang's row reads Creating under its claim, with every pod of the new
// gang Ready: the roll of that Instance is not finished. Once the old
// gang's pods have left, both Instances read Ready on version 2 with no
// operation within two ticks.
func TestGangSurgeResume_TheRowsStayOpenWhileTheOldGangLeavesAndCloseAfter(t *testing.T) {
	cfg := resumeConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain, router: true}}, grace: 2 * time.Minute}
	w := newResumeWorld(t, cfg)
	w.reachIdle()
	w.push(fixedImage)
	w.path = append(w.path, "restart in the first pass before its first write")
	w.restartTick(0)
	w.gapTick()
	openWhileLeaving := 0
	for i := 0; i < resumeSettleTicks && !w.complete(); i++ {
		w.tick()
		source, surgeIdx, ok := w.openPair()
		if !ok || w.leavingPods(source.Index) == 0 {
			continue
		}
		w.requirePairOpenWhileLeaving(t, source, surgeIdx)
		openWhileLeaving++
	}
	if openWhileLeaving < 2 {
		t.Fatalf("the pair should read open across at least two ticks while the old gang leaves under a two-minute grace; read it %d time(s): %s", openWhileLeaving, w.picture())
	}
	w.requireRollFinished(t, 4)
}

// leavingPods counts the pods of Instance idx on the gang side that are
// being deleted.
func (w *resumeWorld) leavingPods(idx int32) int {
	leaving := 0
	for _, pod := range w.pods(w.side) {
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx && pod.DeletionTimestamp != nil {
			leaving++
		}
	}
	return leaving
}

// requirePairOpenWhileLeaving fails the test unless a pair whose old gang
// is leaving reads as the engine keeps it: the source Updating at its
// drain step, the replacement Creating under its claim, and every pod of
// the new gang Ready on the target.
func (w *resumeWorld) requirePairOpenWhileLeaving(t *testing.T, source *workloadtypes.InstanceStatus, surgeIdx int32) {
	t.Helper()
	replacement := w.side.h.instance(surgeIdx)
	if replacement == nil || replacement.Phase != workloadtypes.InstancePhaseCreating || replacement.Operation == nil ||
		source.Phase != workloadtypes.InstancePhaseUpdating || source.Operation.Step != workloadtypes.UpdateStepSurgeDrain {
		t.Fatalf("while the old gang of Instance %d leaves, the pair should read Updating/SurgeDrain and Creating under the claim; got %s", source.Index, w.picture())
	}
	target := query.RevisionFromName(w.side.h.target.Name).Hash()
	for _, pod := range w.side.h.podsOf(surgeIdx) {
		if !podConditionTrue(pod, corev1.PodReady) || pod.Labels[query.LabelRevisionHash] != target {
			t.Fatalf("the new gang at %d should be Ready on version 2 while the old gang leaves; got %s", surgeIdx, w.picture())
		}
	}
}

// requireRollFinished fails the test unless the roll is complete with
// every row of the gang side Ready on the target with no operation, pods
// pods standing, and no finding outside the expected classes.
func (w *resumeWorld) requireRollFinished(t *testing.T, pods int) {
	t.Helper()
	if !w.complete() {
		t.Fatalf("the roll should finish once the old gangs have left; got %s", w.picture())
	}
	for _, r := range w.rows(w.side) {
		if r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil || r.RunningRevision != w.side.h.target.Name {
			t.Fatalf("every row should read Ready on version 2 with no operation; got %s", w.picture())
		}
	}
	if got := len(w.pods(w.side)); got != pods {
		t.Fatalf("%d pods should stand; got %d: %s", pods, got, w.picture())
	}
	for class := range w.findings {
		if !resumeExpectedClasses[class] {
			t.Errorf("%s: %s", class, w.findings[class].message)
		}
	}
}

// TestGangSurgeResume_ADeathBetweenThePromoteAndTheRemoveEndsThePairAsAScaleDown
// holds the current picture of a manager that dies inside the pass that ends a
// pair, after its first write: the new gang is promoted Ready on version
// 2, the old gang's row still carries the surge operation, and the process
// dies. The next manager's plan counts the promoted gang and the old row
// as two Instances for a spec of two and removes the old row with its
// scale-down wave, under a Delete operation, before the update pass
// reaches the pair: the roll finishes with the right two Instances on
// version 2 and the second Instance's roll follows, but the cut pair's
// completion is never published and the status shows an Instance deleted
// that nobody scaled down. A change of behaviour flips the last two
// checks: the pair ends through its own removal, with its completion event
// and no Delete operation.
func TestGangSurgeResume_ADeathBetweenThePromoteAndTheRemoveEndsThePairAsAScaleDown(t *testing.T) {
	cfg := resumeConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain}}}
	w := newResumeWorld(t, cfg)
	w.reachIdle()
	ticks := w.recordRoll(resumeSettleTicks)
	ending := -1
	rows := int(w.rcfg.shape.prefill) + 1
	for i, rt := range ticks {
		if rt.rowsAfter < rows && rt.writes >= 2 {
			ending = i
			break
		}
		rows = rt.rowsAfter
	}
	if ending < 0 {
		t.Fatalf("no recorded tick removed a source row with two writes; the roll took %d ticks", len(ticks))
	}
	w.play(ticks, resumeProbe{tick: ending, writes: 1, gap: 1, move: resumeMoveNone}, resumeSettleTicks)
	if !w.complete() || len(w.rows(w.side)) != 2 {
		t.Fatalf("the roll should finish with two Instances after the death between the promote and the remove; got %s", w.picture())
	}
	if created, gang := w.podsCreated(), int(w.podsPerInstance(w.side)); created != gang {
		t.Errorf("after the death only the second Instance's new gang should be built (%d pods); %d pod(s) were", gang, created)
	}
	for class := range w.findings {
		if !resumeExpectedClasses[class] && knownResumeClasses[class] == "" {
			t.Errorf("%s: %s", class, w.findings[class].message)
		}
	}
	if _, found := w.findings["instance-deleted-with-no-scale-down"]; !found {
		t.Errorf("expected the scale-down wave to remove the old row under a Delete operation; the model read %v", classesOf(w.findings))
	}
	if n := w.completionEvents(0); n != 0 {
		t.Errorf("expected no completion event for the cut pair after the death; %d completion event(s) named Instance 0", n)
	}
}

// TestGangSurgeResume_APushBackAfterTheRecreatesFirstWriteRebuildsTheRunningRevision
// holds the recreate rule's outcome in the window a restart
// opens. Two gangs of four under RecreatePod, version 2 pushed; the
// manager dies after the first write of the pass that opens the first
// Instance's recreate (the row written as Update/Drain toward version 2),
// before any pod is deleted; the operator pushes version 1 back while no
// manager runs. The next manager restarts the drain toward version 1, as
// the recreate rule says for any new target during the drain, and rebuilds
// the gang on the revision it already runs: the four pods of the Instance
// are built again on version 1 and the roll ends with both Instances on
// version 1.
func TestGangSurgeResume_APushBackAfterTheRecreatesFirstWriteRebuildsTheRunningRevision(t *testing.T) {
	cfg := resumeConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 4}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategyRecreatePod}}}
	w := newResumeWorld(t, cfg)
	w.reachIdle()
	ticks := w.recordRoll(resumeSettleTicks)
	if ticks[0].writes < 2 {
		t.Fatalf("the pass that opens the recreate should write the row before it deletes a pod; it made %d write(s)", ticks[0].writes)
	}
	w.play(ticks, resumeProbe{tick: 0, writes: 1, gap: 1, move: resumePushBack}, resumeSettleTicks)
	if !w.complete() || len(w.rows(w.side)) != 2 {
		t.Fatalf("the roll should end with both Instances on version 1; got %s", w.picture())
	}
	for _, r := range w.rows(w.side) {
		if r.RunningRevision != w.side.h.target.Name || r.Operation != nil {
			t.Fatalf("both Instances should run version 1 with no operation; got %s", w.picture())
		}
	}
	if _, found := w.findings["set-built-twice"]; !found {
		t.Errorf("expected the gang to be rebuilt on the revision it runs; the model read %v: %s", classesOf(w.findings), w.picture())
	}
	if created, gang := w.podsCreated(), int(w.podsPerInstance(w.side)); created != gang {
		t.Errorf("expected the one Instance's gang to be built again (%d pods); %d pod(s) were", gang, created)
	}
	for class := range w.findings {
		if !resumeExpectedClasses[class] && knownResumeClasses[class] == "" {
			t.Errorf("%s: %s", class, w.findings[class].message)
		}
	}
}

// completionEvents counts the gang surge completion events the probe
// recorded for the pair whose source is Instance sourceIdx.
func (w *resumeWorld) completionEvents(sourceIdx int32) int {
	key := workloadtypes.InstanceKey(w.side.comp, sourceIdx) + " gang surge complete"
	n := 0
	for _, event := range w.side.h.events {
		if strings.Contains(event, string(workloadtypes.EventReasonRecreateUpdateCompleted)) && strings.Contains(event, key) {
			n++
		}
	}
	return n
}

// TestGangSurgeResume_AScaleUpInThePassThatOpensAPairTakesTheNextIndex
// holds a scale-up that lands in the pass that opens a gang surge, restart
// or not. Two gangs of two under SurgeThenDrain; the first Instance's
// surge finishes and frees index 0 in one pass; the operator asks for
// three Instances before the next; that pass opens the second Instance's
// surge at index 0 and leaves the index to it. The new Instance is built
// on the next pass at index 3, the surge's replacement at index 0: one
// replacement index for the second Instance, four pods built for the four
// the roll and the scale-up need, no Instance deleted, three Instances on
// version 2 at the end.
func TestGangSurgeResume_AScaleUpInThePassThatOpensAPairTakesTheNextIndex(t *testing.T) {
	cfg := resumeConfig{scaleConfig: scaleConfig{shape: scaleShape{2, 0, 2}, settings: scaleSettings{prefill: workloadtypes.UpdateStrategySurgeThenDrain}}}
	w := newResumeWorld(t, cfg)
	w.reachIdle()
	ticks := w.recordRoll(resumeSettleTicks)
	freed := -1
	rows := int(w.rcfg.shape.prefill) + 1
	for i, rt := range ticks {
		if rt.rowsAfter < rows {
			freed = i
			break
		}
		rows = rt.rowsAfter
	}
	if freed < 0 {
		t.Fatalf("no recorded tick freed the first source's index; the roll took %d ticks", len(ticks))
	}
	w.play(ticks, resumeProbe{tick: freed, writes: resumeAllWrites, gap: 0, move: resumeScaleUp}, resumeSettleTicks)
	if !w.complete() || w.side.h.replicas != 3 || len(w.rows(w.side)) != 3 {
		t.Fatalf("the roll should finish with three Instances; got %s", w.picture())
	}
	if created := w.podsCreated(); created != 4 {
		t.Errorf("four pods should be built for the four the roll and the scale-up need; got %d", created)
	}
	if claim, named := w.lastClaim[1]; !named || claim.index != 0 {
		t.Errorf("the second Instance should keep index 0 as its one replacement index; named=%t last=%d", named, claim.index)
	}
	for class := range w.findings {
		if !resumeExpectedClasses[class] {
			t.Errorf("%s: %s (classes read: %v)", class, w.findings[class].message, classesOf(w.findings))
		}
	}
}

// classesOf lists the classes of a findings map in order.
func classesOf(findings map[string]scaleFinding) []string {
	out := make([]string, 0, len(findings))
	for class := range findings {
		out = append(out, class)
	}
	sort.Strings(out)
	return out
}

// Accounting for updates already in progress after a manager restart.

// This file drives the real engine through a manager restart at
// every step of an in-place roll. An in-place roll keeps each pod and
// patches its image: the engine writes the Instance's row Updating, turns
// the pod's serving gate off, waits for the routed Service to drop the
// pod, patches the pod, and once the kubelet runs the new image turns the
// gate back on and writes the row Ready. The budget (maxUnavailable) says
// how many Instances may be out of rotation at once. The manager keeps
// nothing of a roll in memory: a restarted manager must find the Instances
// already out from the rows and the pods.
//
// The world is one Component of single-pod Instances on the recovery
// harness, with no coordination gate wired, so the Instance engine's own
// budget is the only pacing. Every manager pass is workload.Reconcile:
// workload.Plan reads the selection (escalation.CurrentUnavailableInFlight
// over the rows, ops.InstanceNotServingOutsideRoll and
// ops.RolledInstanceNotServing over the pass's pod list), the update pass
// admits starts through escalation.BudgetDenies and runs ops.UpdateWithPods
// (the in-place phases of ops/update_inplace.go, the row writes of
// status/decision.go that open and end an in-place roll, and
// podreadiness.MarkPodNotServing). The kubelet and the EndpointSlice
// controller are steps of their own, so a pass can run before the kubelet
// has cleared Ready on a pod whose gate is off. The headless Service
// publishes not-ready addresses, as the rendered one does, so the status
// publication (status.CountAvailablePods) is read against the slices
// a real cluster holds.
//
// The plain roll from version 1 to version 2 is recorded pass by pass
// with the number of apiserver writes each pass made. Every probe restores
// the world before one pass and ends the manager there: the first k writes
// of the pass land and every later call fails, or the whole pass lands and
// the restart comes after it. The write the manager was sending when it
// died may be kept in flight and land after the next manager's first pass.
// The world then moves without a manager for the Lease wait (the kubelet
// alone, the kubelet and the endpoints, or both twice), a second restart
// may cut the new manager's first pass, and the roll is played to its end.
//
// The new manager's first pass may also read an older picture than the
// cluster holds. Its rows and its pods come from an informer cache, and a
// cache filled from a lagging apiserver can be behind what the manager
// before it acted on. The model keeps the rows and the pods every step of
// the recorded roll left, and a probe hands the first pass the rows of one
// step and the pods of another; every write still goes to the cluster as
// it is, and every read the engine makes live stays live.
//
// After every step, and after every write a pass lands, the model reads
// the pods and the rows: no more Instances than the budget have the gate
// off, are out of rotation, or carry an open roll; a gate is off only
// under an open roll; no pod is replaced; no repair opens; no Instance
// that finished rolls again; and the roll ends with every Instance on
// version 2. OME_RESTART_IN_PLACE_HUNT=full widens the shapes and the
// probes; OME_RESTART_IN_PLACE_HUNT_ONLY=<text> keeps the shapes whose
// name carries the text.
//
// The model also measures open updates and live pods when a manager
// reads an older copy during a recreate or a surge.

const (
	restartRollFullEnv = "OME_RESTART_IN_PLACE_HUNT"
	restartRollOnlyEnv = "OME_RESTART_IN_PLACE_HUNT_ONLY"
	// restartRollPassGap is the model clock between two manager passes.
	restartRollPassGap = 2 * time.Second
	// restartRollShortWait is the wait for a Lease the old manager released
	// as it stopped.
	restartRollShortWait = time.Second
	// restartRollTicksPerInstance bounds the passes a roll may take, per
	// Instance, before it is read as never ending.
	restartRollTicksPerInstance = 16
	// restartRollAllWrites is the probe whose restart comes after the
	// pass: every write of the pass lands.
	restartRollAllWrites = -1
	// restartRollNoSecond is the probe with one restart only.
	restartRollNoSecond = -2
)

// restartRollShape is one configuration of the roll.
type restartRollShape struct {
	instances int32
	budget    int32
	strategy  workloadtypes.UpdateStrategyType
	policy    workloadtypes.RestartPolicy
	// slowNode runs the kubelet and the endpoint controller after every
	// second pass, so a pass meets pods the node has not caught up on.
	slowNode bool
	// sparse keeps the probes that restart after a pass, with or without
	// the node catching up, and after each prefix of its writes.
	sparse bool
}

func (s restartRollShape) String() string {
	node := "prompt-node"
	if s.slowNode {
		node = "slow-node"
	}
	return fmt.Sprintf("%d-at-%d-%s-%s-%s", s.instances, s.budget, s.strategy, s.policy, node)
}

// restartRollGap is what the node does while no manager runs.
type restartRollGap uint8

const (
	restartGapNone restartRollGap = iota
	restartGapKubelet
	restartGapNode
	restartGapNodeTwice
)

var restartRollGaps = []restartRollGap{restartGapNone, restartGapKubelet, restartGapNode, restartGapNodeTwice}

var restartRollGapNames = [...]string{"nothing", "kubelet", "kubelet+endpoints", "kubelet+endpoints twice"}

// restartRollProbe is one restart: the pass the manager dies in or after,
// how many of its writes land, whether the next write stays in flight, the
// Lease wait and what the node does in it, and the writes of the new
// manager's first pass that land before a second restart.
type restartRollProbe struct {
	tick  int
	lands int
	late  bool
	wait  time.Duration
	gap   restartRollGap
	again int
	// rowsBack and podsBack are how many recorded steps behind the pass
	// the first pass of the new manager reads its rows and its pods; zero
	// reads them as they are.
	rowsBack int
	podsBack int
}

func (p restartRollProbe) String() string {
	lands := "every write lands"
	if p.lands != restartRollAllWrites {
		lands = fmt.Sprintf("%d write(s) land", p.lands)
	}
	if p.late {
		lands += ", the next in flight"
	}
	again := ""
	if p.again != restartRollNoSecond {
		again = fmt.Sprintf(", second restart after %d write(s) of the first pass", p.again)
		if p.again == restartRollAllWrites {
			again = ", second restart after the first pass"
		}
	}
	behind := ""
	if p.rowsBack != 0 || p.podsBack != 0 {
		behind = fmt.Sprintf(", first pass reads rows %d step(s) and pods %d step(s) behind", p.rowsBack, p.podsBack)
	}
	return fmt.Sprintf("restart at pass %d (%s), Lease wait %s, node does %s%s%s", p.tick, lands, p.wait, restartRollGapNames[p.gap], again, behind)
}

// restartRollTick is one pass of the recorded plain roll: the world
// before it and the writes it made.
type restartRollTick struct {
	before *restartRollSnapshot
	writes int
	// seen is the recorded step the pass left: an index into the world's
	// observations.
	seen int
}

// restartRollObservation is the rows and the pods one step left, as a
// cache that stopped there would serve them.
type restartRollObservation struct {
	rows []workloadtypes.InstanceStatus
	pods []corev1.Pod
}

type restartRollSnapshot struct {
	harness  *repairSnapshot
	finished map[int32]bool
}

// restartRollReading is what one step leaves: the Instances whose pod has
// the serving gate off, the Instances with no pod Ready and in rotation,
// and the Instances whose row carries an open roll.
type restartRollReading struct {
	gateOff  []int32
	out      []int32
	updating []int32
}

type restartRollWorld struct {
	instanceWriter bool
	t              *testing.T
	shape          restartRollShape
	h              *recoveryHarness
	rebuild        *repairWorld
	// born is the pod each Instance had when the roll began.
	born map[int32]ktypes.UID
	// finished lists the Instances a step has shown settled on version 2.
	finished map[int32]bool
	// findings keeps the first picture of every class a step broke.
	findings map[string]string
	// path names the steps since the last restore, for a picture.
	path   []string
	passes int
	digest uint64
	// passErr is the error of the last pass, nil when it returned none.
	passErr error
	// seen holds what every step of the recorded roll left, the push
	// first.
	seen []restartRollObservation
	// behind, when set, is what the next pass reads through its cache; the
	// pass takes it and clears it.
	behind *restartRollObservation
}

// newRestartRollWorld converges the shape on version 1 with the routed
// model on and pushes version 2, an image change alone. The budget is the
// number of Instances out at once, or under SurgeThenDrain the number of
// extra pods at once with no Instance out.
func newRestartRollWorld(t *testing.T, shape restartRollShape) *restartRollWorld {
	t.Helper()
	surge, unavailable := int32(0), shape.budget
	if shape.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		surge, unavailable = shape.budget, 0
	}
	h := offTargetCrashHarness(t, false, shape.strategy, surge, unavailable, shape.policy, shape.instances)
	h.routed = true
	w := &restartRollWorld{
		t: t, shape: shape, h: h,
		rebuild:  &repairWorld{t: t, scheme: makeScheme(t)},
		born:     map[int32]ktypes.UID{},
		finished: map[int32]bool{},
		findings: map[string]string{},
	}
	for i := 0; i < 2; i++ {
		w.kubelet()
		w.endpoints()
		w.pass(nil, nil)
	}
	for idx, pods := range w.podsByInstance() {
		if len(pods) == 1 {
			w.born[idx] = pods[0].UID
		}
	}
	if len(w.born) != int(shape.instances) {
		t.Fatalf("%s: %d Instances have one pod before the push, want %d", shape, len(w.born), shape.instances)
	}
	h.setTarget(h.revFixed, fixedImage)
	return w
}

func (w *restartRollWorld) kubelet() {
	w.h.kubelet()
	w.path = append(w.path, "kubelet")
}

// endpoints runs the endpoint controller and then lists every live pod of
// the headless Service as Ready, as a Service that publishes not-ready
// addresses does.
func (w *restartRollWorld) endpoints() {
	h := w.h
	h.endpointController()
	slice := &discoveryv1.EndpointSlice{}
	name := query.HeadlessServiceName(recoveryOwner, h.component) + "-endpoints"
	if err := h.c.Get(h.ctx, ktypes.NamespacedName{Namespace: recoveryNS, Name: name}, slice); err != nil {
		w.t.Fatalf("read the headless Service's slice: %v", err)
	}
	ready := true
	for i := range slice.Endpoints {
		if terminating := slice.Endpoints[i].Conditions.Terminating; terminating == nil || !*terminating {
			slice.Endpoints[i].Conditions.Ready = &ready
		}
	}
	if err := h.c.Update(h.ctx, slice); err != nil {
		w.t.Fatalf("publish not-ready addresses: %v", err)
	}
	w.path = append(w.path, "endpoints")
}

// pass runs one manager pass: a new process every time, with nothing kept
// from the pass before. cut, when set, is the manager dying inside the
// pass; sent, when set, receives the write it was sending when it died.
// It reports whether the manager died.
func (w *restartRollWorld) pass(cut *passCut, sent *func() error) bool {
	h := w.h
	live := h.c
	w.passErr = nil
	watched := &writeWatch{Client: live, landed: func() {
		held := h.c
		h.c = live
		w.check()
		h.c = held
	}}
	h.c = watched
	if cut != nil {
		dying := &cutClient{Client: watched, cut: cut}
		h.c = dying
		if sent != nil {
			h.c = &inFlightClient{cutClient: dying, sent: sent}
		}
	}
	deps := workloadtypes.Deps{Client: h.c, APIReader: h.c, Expectations: workloadtypes.NewExpectations()}
	if h.recorder != nil {
		deps.Recorder = h.eventSink()
	}
	in := h.buildInput()
	in.ApplyInstanceMutationsWithRetryBlock = h.applyInstanceMutations
	if w.instanceWriter {
		in.ApplyInstanceMutations = func(ctx context.Context, mutations []workloadtypes.InstanceMutation) error {
			return h.applyInstanceMutations(ctx, mutations, "", nil)
		}
	}
	// No coordination gate is wired, and an adapter that wires none hands
	// the pass no collector for the holds its operations observe.
	in.DrainHolds = nil
	if behind := w.behind; behind != nil {
		w.behind = nil
		if behind.rows != nil {
			in.ObservedState.InstanceStatuses = cloneTestInstanceStatuses(behind.rows)
		}
		if behind.pods != nil {
			deps.Client = &agedPodCache{Client: h.c, pods: behind.pods}
		}
	}
	plan, err := workload.BuildPlan(h.component, h.desired, in.ObservedState)
	if err != nil {
		w.t.Fatalf("BuildPlan: %v", err)
	}
	_, w.passErr = workload.Reconcile(h.ctx, deps, in, plan, h.target)
	h.c = live
	h.drainEvents()
	w.passes++
	if cut != nil && cut.hit {
		w.passErr = nil
		w.path = append(w.path, fmt.Sprintf("pass cut after %d write(s)", cut.writes-1))
		return true
	}
	w.path = append(w.path, "pass")
	h.publish(plan)
	if status.RolloutComplete(h.irStatuses(), h.target.Name) {
		h.currentRevision = h.target.Name
	}
	return false
}

// countedPass runs one pass to its end and returns how many writes it
// sent.
func (w *restartRollWorld) countedPass() int {
	count := &passCut{left: math.MaxInt32}
	w.pass(count, nil)
	return count.writes
}

func (c *agedPodCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	out, ok := list.(*corev1.PodList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	out.Items = out.Items[:0]
	for i := range c.pods {
		pod := &c.pods[i]
		if options.Namespace != "" && pod.Namespace != options.Namespace {
			continue
		}
		if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		out.Items = append(out.Items, *pod.DeepCopy())
	}
	return nil
}

func (c *agedPodCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	out, ok := obj.(*corev1.Pod)
	if !ok {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	for i := range c.pods {
		if c.pods[i].Namespace == key.Namespace && c.pods[i].Name == key.Name {
			c.pods[i].DeepCopyInto(out)
			return nil
		}
	}
	return apierrors.NewNotFound(corev1.Resource("pods"), key.Name)
}

// observe copies the rows and the pods as they are.
func (w *restartRollWorld) observe() restartRollObservation {
	list := &corev1.PodList{}
	if err := w.h.c.List(w.h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	return restartRollObservation{rows: w.h.irStatuses(), pods: list.Items}
}

// readBehind makes the next pass read its rows rowsBack recorded steps
// before step now and its pods podsBack steps before it. Zero leaves that
// half as the cluster holds it; a count past the push reads the push.
func (w *restartRollWorld) readBehind(now, rowsBack, podsBack int) {
	if rowsBack == 0 && podsBack == 0 {
		return
	}
	behind := &restartRollObservation{}
	if rowsBack != 0 {
		behind.rows = w.seen[max(now-rowsBack, 0)].rows
	}
	if podsBack != 0 {
		behind.pods = w.seen[max(now-podsBack, 0)].pods
	}
	w.behind = behind
}

// selection is the update selection the plan of a pass run now would
// read: what a new manager counts before it admits a start.
func (w *restartRollWorld) selection() *workload.UpdateSelection {
	h := w.h
	in := h.buildInput()
	in.ObservedState.IndexRows()
	in.RevisionBorn = h.target.CreationTimestamp.Time
	in.Pacing, in.PromoteWindow, in.PassWake = &workloadtypes.APIPacing{}, &workloadtypes.PromoteWindow{}, &workloadtypes.PassWake{}
	in.Swept, in.Held = &workloadtypes.SweptPods{}, &workloadtypes.HeldInstances{}
	plan, err := workload.BuildPlan(h.component, h.desired, in.ObservedState)
	if err != nil {
		w.t.Fatalf("BuildPlan: %v", err)
	}
	deps := workloadtypes.Deps{Client: h.c, APIReader: h.c, Expectations: workloadtypes.NewExpectations()}
	snapshot := workload.NewObservedSnapshot(deps, in, plan.Component, in.ObservedState.InstanceStatuses)
	decision, err := workload.Plan(h.ctx, in, plan, h.target, snapshot)
	if err != nil {
		w.t.Fatalf("Plan: %v", err)
	}
	for _, action := range decision.Actions {
		if action.Update != nil {
			return action.Update
		}
	}
	return nil
}

// writeWatch tells the model when a write has landed, so it reads the
// cluster between two writes of one pass as well as after the pass.
type writeWatch struct {
	client.Client
	landed func()
}

func (c *writeWatch) wrote(err error) error {
	if err == nil {
		c.landed()
	}
	return err
}

func (c *writeWatch) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.wrote(c.Client.Update(ctx, obj, opts...))
}

func (c *writeWatch) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.wrote(c.Client.Patch(ctx, obj, patch, opts...))
}

func (c *writeWatch) Status() client.SubResourceWriter {
	return &writeWatchStatus{SubResourceWriter: c.Client.Status(), owner: c}
}

// writeWatchStatus is the status writer of writeWatch.
type writeWatchStatus struct {
	client.SubResourceWriter
	owner *writeWatch
}

func (s *writeWatchStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return s.owner.wrote(s.SubResourceWriter.Update(ctx, obj, opts...))
}

func (s *writeWatchStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	return s.owner.wrote(s.SubResourceWriter.Patch(ctx, obj, patch, opts...))
}

// inFlightClient is the apiserver as a dying manager sees it, for a
// manager whose first refused write was already on the wire: the write is
// kept as it was sent, to land later.
type inFlightClient struct {
	*cutClient
	sent *func() error
}

// sending reports whether the next write is the one the cut refuses first.
func (c *inFlightClient) sending() bool {
	return c.cut.left <= 0 && !c.cut.hit && *c.sent == nil
}

func (c *inFlightClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if c.sending() {
		wire := obj.DeepCopyObject().(client.Object)
		*c.sent = func() error { return c.Client.Update(ctx, wire, opts...) }
	}
	return c.cutClient.Update(ctx, obj, opts...)
}

func (c *inFlightClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.sending() {
		wire := obj.DeepCopyObject().(client.Object)
		*c.sent = func() error { return c.Client.Patch(ctx, wire, patch, opts...) }
	}
	return c.cutClient.Patch(ctx, obj, patch, opts...)
}

func (c *inFlightClient) Status() client.SubResourceWriter {
	return &inFlightStatusWriter{SubResourceWriter: c.cutClient.Status(), live: c.Client.Status(), owner: c}
}

// inFlightStatusWriter is the status writer of inFlightClient.
type inFlightStatusWriter struct {
	client.SubResourceWriter
	live  client.SubResourceWriter
	owner *inFlightClient
}

func (s *inFlightStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if s.owner.sending() {
		wire := obj.DeepCopyObject().(client.Object)
		*s.owner.sent = func() error { return s.live.Update(ctx, wire, opts...) }
	}
	return s.SubResourceWriter.Update(ctx, obj, opts...)
}

func (s *inFlightStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if s.owner.sending() {
		wire := obj.DeepCopyObject().(client.Object)
		*s.owner.sent = func() error { return s.live.Patch(ctx, wire, patch, opts...) }
	}
	return s.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func (w *restartRollWorld) podsByInstance() map[int32][]*corev1.Pod {
	list := &corev1.PodList{}
	if err := w.h.c.List(w.h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	return query.BucketPodsByInstanceIdx(pods)
}

func (w *restartRollWorld) read() restartRollReading {
	return w.readOf(w.podsByInstance(), w.h.irStatuses())
}

// readOf is read over pods and rows already listed.
func (w *restartRollWorld) readOf(byInstance map[int32][]*corev1.Pod, rows []workloadtypes.InstanceStatus) restartRollReading {
	var r restartRollReading
	for idx := int32(0); idx < w.shape.instances; idx++ {
		gateOn, serving := false, false
		for _, pod := range byInstance[idx] {
			gateOn = gateOn || podreadiness.IsServing(pod)
			serving = serving || podreadiness.ReadyAndServing(pod)
		}
		if !gateOn {
			r.gateOff = append(r.gateOff, idx)
		}
		if !serving {
			r.out = append(r.out, idx)
		}
	}
	for _, row := range rows {
		if row.Phase == workloadtypes.InstancePhaseUpdating || row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate {
			r.updating = append(r.updating, row.Index)
		}
	}
	return r
}

// note records the first picture of a class.
func (w *restartRollWorld) note(class, format string, args ...any) {
	if _, seen := w.findings[class]; seen {
		return
	}
	w.findings[class] = fmt.Sprintf(format, args...) + "\n  steps: " + strings.Join(w.path, ", ") + "\n" + w.picture()
}

// picture is the rows and the pods, one line per Instance.
func (w *restartRollWorld) picture() string {
	rows := map[int32]workloadtypes.InstanceStatus{}
	for _, row := range w.h.irStatuses() {
		rows[row.Index] = row
	}
	byInstance := w.podsByInstance()
	var b strings.Builder
	for idx := int32(0); idx < w.shape.instances; idx++ {
		row := rows[idx]
		step := "-"
		if row.Operation != nil {
			step = string(row.Operation.Type) + "/" + row.Operation.Step
		}
		fmt.Fprintf(&b, "  Instance %d: row %s %s on %q", idx, row.Phase, step, row.RunningRevision)
		for _, pod := range byInstance[idx] {
			fmt.Fprintf(&b, "; pod image=%s gate=%v ready=%v", pod.Spec.Containers[0].Image, podreadiness.IsServing(pod), podreadiness.IsPodReady(pod))
		}
		b.WriteString("\n")
	}
	return b.String()
}

// check reads the world after a step and records every class it breaks.
func (w *restartRollWorld) check() restartRollReading {
	pods, rows := w.podsByInstance(), w.h.irStatuses()
	r := w.readOf(pods, rows)
	budget := int(w.shape.budget)
	if len(r.gateOff) > budget {
		w.note("more-gates-off-than-the-budget", "Instances %v have the serving gate off at a budget of %d", r.gateOff, budget)
	}
	if len(r.out) > budget {
		w.note("more-instances-out-than-the-budget", "Instances %v are out of rotation at a budget of %d", r.out, budget)
	}
	if len(r.updating) > budget {
		w.note("more-rows-rolling-than-the-budget", "Instances %v carry an open roll at a budget of %d", r.updating, budget)
	}
	for _, idx := range r.gateOff {
		if !slices.Contains(r.updating, idx) {
			w.note("a-gate-is-off-under-no-open-roll", "the serving gate of Instance %d is off and its row carries no open roll", idx)
		}
	}
	if w.passErr != nil {
		w.note("a-pass-fails", "the pass returned %v", w.passErr)
	}
	w.checkPods(pods)
	w.checkRows(rows)
	hash := fnv.New64a()
	fmt.Fprintf(hash, "%d|%v|%v|%v", w.digest, r.gateOff, r.out, r.updating)
	w.digest = hash.Sum64()
	return r
}

// checkPods holds every Instance to the pod it began the roll with.
func (w *restartRollWorld) checkPods(byInstance map[int32][]*corev1.Pod) {
	for idx, pods := range byInstance {
		if len(pods) != 1 || pods[0].UID != w.born[idx] || pods[0].DeletionTimestamp != nil {
			w.note("a-pod-is-replaced", "Instance %d no longer has the one pod it began the roll with", idx)
		}
	}
}

// checkRows reads the rows for a repair and for a finished Instance
// rolling again.
func (w *restartRollWorld) checkRows(rows []workloadtypes.InstanceStatus) {
	for _, row := range rows {
		if row.Phase == workloadtypes.InstancePhaseRestarting || row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationRestart {
			w.note("a-repair-opens", "Instance %d is under a repair during the roll", row.Index)
		}
		settled := w.settled(row)
		if w.finished[row.Index] && !settled {
			w.note("a-finished-instance-rolls-again", "Instance %d had finished on version 2 and its row reads %s again", row.Index, row.Phase)
		}
		if settled {
			w.finished[row.Index] = true
		}
	}
}

// settled reports whether a row is Ready on version 2 with no operation.
func (w *restartRollWorld) settled(row workloadtypes.InstanceStatus) bool {
	return row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil && row.RunningRevision == w.h.target.Name
}

// complete reports whether every Instance serves version 2 with its row
// settled.
func (w *restartRollWorld) complete() bool {
	settled := int32(0)
	rows := w.h.irStatuses()
	for _, row := range rows {
		if w.settled(row) {
			settled++
		}
	}
	if settled != w.shape.instances {
		return false
	}
	byInstance := w.podsByInstance()
	if r := w.readOf(byInstance, rows); len(r.out) != 0 || len(r.updating) != 0 {
		return false
	}
	for _, pods := range byInstance {
		for _, pod := range pods {
			if pod.Spec.Containers[0].Image != fixedImage {
				return false
			}
		}
	}
	return true
}

func (w *restartRollWorld) snapshot() *restartRollSnapshot {
	return &restartRollSnapshot{harness: snapshotHarness(w.h), finished: cloneMap(w.finished)}
}

func (w *restartRollWorld) restore(snap *restartRollSnapshot) {
	w.h = w.rebuild.restore(snap.harness)
	w.finished = cloneMap(snap.finished)
	w.path = w.path[:0]
	w.digest = 0
	w.passErr = nil
}

// nodeRuns reports whether the node catches up after the pass of tick.
func (w *restartRollWorld) nodeRuns(tick int) bool {
	return !w.shape.slowNode || tick%2 == 1
}

// record plays the plain roll and returns its passes.
func (w *restartRollWorld) record() []restartRollTick {
	w.t.Helper()
	var ticks []restartRollTick
	bound := restartRollTicksPerInstance * int(w.shape.instances)
	w.seen = append(w.seen[:0], w.observe())
	for tick := 0; !w.complete(); tick++ {
		if tick >= bound {
			w.t.Fatalf("%s: the plain roll is not complete after %d passes\n%s", w.shape, bound, w.picture())
		}
		snap := w.snapshot()
		count := &passCut{left: math.MaxInt32}
		w.pass(count, nil)
		ticks = append(ticks, restartRollTick{before: snap, writes: count.writes, seen: len(w.seen)})
		w.seen = append(w.seen, w.observe())
		w.h.clk.Step(restartRollPassGap)
		w.check()
		if w.nodeRuns(tick) {
			w.kubelet()
			w.endpoints()
			w.seen = append(w.seen, w.observe())
			w.check()
		}
	}
	return ticks
}

// playOut runs the roll on from tick until it is complete.
func (w *restartRollWorld) playOut(tick int) {
	limit := restartRollTicksPerInstance * int(w.shape.instances)
	for bound := tick + limit; !w.complete(); tick++ {
		if tick >= bound {
			w.note("the-roll-never-ends", "the roll is not complete %d passes after the restart", limit)
			return
		}
		if w.nodeRuns(tick) {
			w.kubelet()
			w.endpoints()
			w.check()
		}
		w.pass(nil, nil)
		w.h.clk.Step(restartRollPassGap)
		w.check()
	}
}

// idle moves the world through the Lease wait with no manager.
func (w *restartRollWorld) idle(wait time.Duration, gap restartRollGap) {
	w.h.clk.Step(wait)
	rounds := 0
	switch gap {
	case restartGapKubelet:
		w.kubelet()
	case restartGapNode:
		rounds = 1
	case restartGapNodeTwice:
		rounds = 2
	}
	for i := 0; i < rounds; i++ {
		w.kubelet()
		w.endpoints()
	}
	w.check()
}

// cutAfter is the manager dying after lands writes of a pass, nil when
// every write lands.
func cutAfter(lands int) *passCut {
	if lands == restartRollAllWrites {
		return nil
	}
	return &passCut{left: lands}
}

// run plays one probe from the recorded roll to the roll's end.
func (w *restartRollWorld) run(ticks []restartRollTick, p restartRollProbe) {
	w.restore(ticks[p.tick].before)
	var sent func() error
	var keep *func() error
	if p.late {
		keep = &sent
	}
	w.pass(cutAfter(p.lands), keep)
	w.check()
	w.idle(p.wait, p.gap)
	if p.again != restartRollNoSecond {
		w.pass(cutAfter(p.again), nil)
		w.check()
		w.idle(p.wait, restartGapNone)
	}
	w.readBehind(ticks[p.tick].seen, p.rowsBack, p.podsBack)
	w.pass(nil, nil)
	w.h.clk.Step(restartRollPassGap)
	w.check()
	if sent != nil {
		landed := sent() == nil
		w.path = append(w.path, fmt.Sprintf("the write in flight arrives (landed=%v)", landed))
		w.check()
	}
	w.playOut(p.tick + 1)
}

// restartRollProbes lists the probes of one recorded roll. The bounded
// list restarts at every pass: after each prefix of its writes under every
// node gap, with the cut write in flight, after a Lease left to expire,
// and twice in a row. The full list crosses the long wait and the write in
// flight with every gap and cuts the second manager's first pass at every
// write of the recorded one.
func (w *restartRollWorld) restartRollProbes(ticks []restartRollTick, full bool) []restartRollProbe {
	if w.shape.sparse {
		return append(sparseRestartProbes(ticks), w.staleReadProbes(ticks, false)...)
	}
	long := 2 * w.h.stuckGrace
	var probes []restartRollProbe
	for tick, recorded := range ticks {
		for lands := restartRollAllWrites; lands < recorded.writes; lands++ {
			for _, gap := range restartRollGaps {
				probes = append(probes, restartRollProbe{tick: tick, lands: lands, wait: restartRollShortWait, gap: gap, again: restartRollNoSecond})
				if full {
					probes = append(probes, restartRollProbe{tick: tick, lands: lands, wait: long, gap: gap, again: restartRollNoSecond})
				}
				if lands != restartRollAllWrites && (full || gap == restartGapNone) {
					probes = append(probes, restartRollProbe{tick: tick, lands: lands, late: true, wait: restartRollShortWait, gap: gap, again: restartRollNoSecond})
				}
			}
			if full || lands == restartRollAllWrites {
				probes = append(probes, w.secondRestarts(tick, lands, recorded.writes, full)...)
			}
		}
		if !full {
			probes = append(probes, restartRollProbe{tick: tick, lands: restartRollAllWrites, wait: long, gap: restartGapNode, again: restartRollNoSecond})
		}
	}
	return append(probes, w.staleReadProbes(ticks, full)...)
}

// restartRollBacks are how far behind the bounded list lets a first pass
// read, in recorded steps: one, two and three writes back, most of one
// Instance's roll, a whole wave and two waves. Every list also reads all
// the way back to the push.
var restartRollBacks = []int{1, 2, 3, 4, 6, 8, 12, 16, 24}

// restartRollSparseBacks are the steps behind the sparse probe list reads:
// one write back and one whole wave. It reads back to the push as well.
var restartRollSparseBacks = []int{1, 12}

// restartRollCrossInstances is the largest shape whose full list reads
// every step back and crosses every number of steps behind for the rows
// with every one for the pods.
const restartRollCrossInstances = 6

// staleReadProbes restarts after every pass and hands the new manager's
// first pass an older picture: the rows and the pods the same number of
// steps behind, then each alone, for the steps of restartRollBacks and
// the push. The bounded sparse shape reads the steps of
// restartRollSparseBacks. For a shape of at most
// restartRollCrossInstances Instances the full list does so for every
// step back and crosses the two.
func (w *restartRollWorld) staleReadProbes(ticks []restartRollTick, full bool) []restartRollProbe {
	var probes []restartRollProbe
	backs := restartRollBacks
	if w.shape.sparse {
		backs = restartRollSparseBacks
	}
	behind := func(tick, rows, pods int) {
		probes = append(probes, restartRollProbe{tick: tick, lands: restartRollAllWrites, wait: restartRollShortWait, gap: restartGapNone, again: restartRollNoSecond, rowsBack: rows, podsBack: pods})
	}
	cross := full && w.shape.instances <= restartRollCrossInstances
	for tick, recorded := range ticks {
		for _, back := range stepsBack(recorded.seen, cross, backs) {
			behind(tick, back, back)
			behind(tick, back, 0)
			behind(tick, 0, back)
			for other := 1; cross && other <= recorded.seen; other++ {
				if other != back {
					behind(tick, back, other)
				}
			}
		}
	}
	return probes
}

// stepsBack lists how far behind a first pass reads after the pass that
// left step seen: every step when every is set, else the steps of backs
// within reach and the push itself.
func stepsBack(seen int, every bool, backs []int) []int {
	var out []int
	for back := 1; back <= seen; back++ {
		if every || back == seen || slices.Contains(backs, back) {
			out = append(out, back)
		}
	}
	return out
}

// sparseRestartProbes restarts after every pass, with and without the node
// catching up in the wait, and after each prefix of the pass's writes.
func sparseRestartProbes(ticks []restartRollTick) []restartRollProbe {
	var probes []restartRollProbe
	for tick, recorded := range ticks {
		probes = append(probes,
			restartRollProbe{tick: tick, lands: restartRollAllWrites, wait: restartRollShortWait, gap: restartGapNone, again: restartRollNoSecond},
			restartRollProbe{tick: tick, lands: restartRollAllWrites, wait: restartRollShortWait, gap: restartGapNode, again: restartRollNoSecond})
		for lands := 0; lands < recorded.writes; lands++ {
			probes = append(probes, restartRollProbe{tick: tick, lands: lands, wait: restartRollShortWait, gap: restartGapNone, again: restartRollNoSecond})
		}
	}
	return probes
}

// secondRestarts are the probes whose new manager dies in its first pass.
func (w *restartRollWorld) secondRestarts(tick, lands, writes int, full bool) []restartRollProbe {
	cuts := []int{restartRollAllWrites, 0, 1}
	if full {
		cuts = cuts[:1]
		for k := 0; k <= writes+1; k++ {
			cuts = append(cuts, k)
		}
	}
	probes := make([]restartRollProbe, 0, len(cuts))
	for _, again := range cuts {
		probes = append(probes, restartRollProbe{tick: tick, lands: lands, wait: restartRollShortWait, gap: restartGapNode, again: again})
	}
	return probes
}

// restartRollResult is one shape's exploration.
type restartRollResult struct {
	shape  restartRollShape
	ticks  int
	probes int
	passes int
	digest uint64
	// findings are the classes the probes whose passes all read the
	// cluster as it is broke; behind, the classes the probes whose first
	// pass reads an older picture broke.
	findings map[string]string
	behind   map[string]string
	took     time.Duration
}

// exploreRestartRoll records the shape's plain roll and plays every probe.
func exploreRestartRoll(t *testing.T, shape restartRollShape, full bool) restartRollResult {
	t.Helper()
	began := time.Now()
	w := newRestartRollWorld(t, shape)
	ticks := w.record()
	if len(w.findings) != 0 {
		t.Fatalf("%s: the plain roll breaks the model's invariants: %v", shape, w.findings)
	}
	result := restartRollResult{shape: shape, ticks: len(ticks), findings: map[string]string{}, behind: map[string]string{}}
	for _, probe := range w.restartRollProbes(ticks, full) {
		w.findings = map[string]string{}
		w.run(ticks, probe)
		result.probes++
		hash := fnv.New64a()
		fmt.Fprintf(hash, "%d|%d", result.digest, w.digest)
		result.digest = hash.Sum64()
		broke := result.findings
		if probe.rowsBack != 0 || probe.podsBack != 0 {
			broke = result.behind
		}
		for class, picture := range w.findings {
			if _, seen := broke[class]; !seen {
				broke[class] = probe.String() + ": " + picture
			}
		}
	}
	result.passes, result.took = w.passes, time.Since(began)
	return result
}

// restartRollShapes lists the configurations: six Instances two at a time
// under both in-place strategies and both restart policies, one of them
// again on a slow node, and twelve at two, the size of a larger decode
// side, on the sparse probe list. The full list runs both sizes on both
// nodes under every strategy and policy, on the whole probe list.
func restartRollShapes(full bool) []restartRollShape {
	var shapes []restartRollShape
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyInPlaceOnly} {
		for _, policy := range []workloadtypes.RestartPolicy{workloadtypes.RestartPolicyNone, workloadtypes.RestartPolicyRecreateInstance} {
			shapes = append(shapes, restartRollShape{instances: 6, budget: 2, strategy: strategy, policy: policy})
			if full {
				shapes = append(shapes,
					restartRollShape{instances: 6, budget: 2, strategy: strategy, policy: policy, slowNode: true},
					restartRollShape{instances: 12, budget: 2, strategy: strategy, policy: policy},
					restartRollShape{instances: 12, budget: 2, strategy: strategy, policy: policy, slowNode: true})
			}
		}
	}
	if !full {
		shapes = append(shapes,
			restartRollShape{instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, policy: workloadtypes.RestartPolicyRecreateInstance, slowNode: true},
			restartRollShape{instances: 12, budget: 2, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, policy: workloadtypes.RestartPolicyRecreateInstance, sparse: true})
	}
	return shapes
}

// TestRestartMidInPlaceRoll_ARestartAtAnyStepKeepsTheRollWithinItsBudget
// restarts the manager at every write of every pass of the roll and holds
// every step after it to the budget: at most two Instances out of
// rotation, no pod replaced, no repair, no finished Instance rolled again,
// and the roll complete on version 2. It holds whether the new manager's
// first pass reads the cluster as it is or an older picture of the rows,
// of the pods, or of both.
//
// Cells: instance/Update/InPlace/ctrl.crash/before, instance/Update/InPlace/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_ARestartAtAnyStepKeepsTheRollWithinItsBudget(t *testing.T) {
	full := os.Getenv(restartRollFullEnv) == "full"
	only := os.Getenv(restartRollOnlyEnv)
	var mu sync.Mutex
	var results []restartRollResult
	began := time.Now()
	t.Run("shapes", func(t *testing.T) {
		for _, shape := range restartRollShapes(full) {
			if only != "" && !strings.Contains(shape.String(), only) {
				continue
			}
			t.Run(shape.String(), func(t *testing.T) {
				t.Parallel()
				result := exploreRestartRoll(t, shape, full)
				for class, picture := range result.findings {
					t.Errorf("%s: %s: %s", shape, class, picture)
				}
				for class, picture := range result.behind {
					t.Errorf("%s: on an older picture: %s: %s", shape, class, picture)
				}
				mu.Lock()
				results = append(results, result)
				mu.Unlock()
			})
		}
	})
	reportRestartRoll(t, results, full, time.Since(began))
}

// reportRestartRoll logs one line per shape and the totals.
func reportRestartRoll(t *testing.T, results []restartRollResult, full bool, took time.Duration) {
	t.Helper()
	sort.Slice(results, func(i, j int) bool { return results[i].shape.String() < results[j].shape.String() })
	probes, passes, findings, behind := 0, 0, 0, 0
	digest := fnv.New64a()
	for _, r := range results {
		probes, passes, findings, behind = probes+r.probes, passes+r.passes, findings+len(r.findings), behind+len(r.behind)
		fmt.Fprintf(digest, "%s|%d;", r.shape, r.digest)
		t.Logf("%s: %d passes in the plain roll, %d probes, %d engine passes, %d finding class(es) on live reads and %d on an older picture, digest %016x, %s",
			r.shape, r.ticks, r.probes, r.passes, len(r.findings), len(r.behind), r.digest, r.took.Round(time.Millisecond))
	}
	t.Logf("restart mid in-place roll (full=%v): %d shapes, %d probes, %d engine passes, %d finding class(es) on live reads and %d on an older picture, digest %016x, %s",
		full, len(results), probes, passes, findings, behind, digest.Sum64(), took.Round(time.Millisecond))
}

// restartRollStory is the shape the lock tests below tell their story on:
// six Instances, two at a time, in place, under the restart policy
// RecreateInstance.
var restartRollStory = restartRollShape{instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategyInPlaceIfPossible, policy: workloadtypes.RestartPolicyRecreateInstance}

// requireOut holds a reading to the Instances named: their gates are off
// and their rows carry the open roll, and no other Instance is touched.
func requireOut(t *testing.T, w *restartRollWorld, r restartRollReading, want []int32, when string) {
	t.Helper()
	if !slices.Equal(r.gateOff, want) || !slices.Equal(r.updating, want) {
		t.Fatalf("%s: gates off on Instances %v and open rolls on %v, want both on %v\n%s", when, r.gateOff, r.updating, want, w.picture())
	}
}

// TestRestartMidInPlaceRoll_ANewManagerCountsEveryInstanceOutByItsRow
// reads, after every step of the plain roll, what a manager started at
// that moment would count against the budget. The count is the rows that
// carry an open roll, read from the replica's status. Every pod whose gate
// is off or whose Ready condition is cleared sits under one of those rows,
// so the plan lists no Instance down beside the roll and none on the
// target that does not serve: nothing is counted twice and nothing is
// missed, whether or not the kubelet has caught up.
//
// Cells: instance/Update/InPlace/ctrl.crash/before
func TestRestartMidInPlaceRoll_ANewManagerCountsEveryInstanceOutByItsRow(t *testing.T) {
	for _, shape := range []restartRollShape{restartRollStory, {instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategyInPlaceOnly, policy: workloadtypes.RestartPolicyNone}} {
		t.Run(shape.String(), func(t *testing.T) {
			w := newRestartRollWorld(t, shape)
			counted := 0
			for tick := 0; !w.complete(); tick++ {
				if tick >= restartRollTicksPerInstance*int(shape.instances) {
					t.Fatalf("the plain roll never completes\n%s", w.picture())
				}
				w.pass(nil, nil)
				w.h.clk.Step(restartRollPassGap)
				counted += requireCountedByRows(t, w, "after a pass")
				w.kubelet()
				counted += requireCountedByRows(t, w, "after the kubelet")
				w.endpoints()
				counted += requireCountedByRows(t, w, "after the endpoints")
			}
			if counted == 0 {
				t.Fatalf("no step of the roll had an Instance out; the test read nothing")
			}
		})
	}
}

// requireCountedByRows holds one moment to the rule above and returns how
// many Instances were out of rotation at it.
func requireCountedByRows(t *testing.T, w *restartRollWorld, when string) int {
	t.Helper()
	r := w.read()
	selection := w.selection()
	if selection == nil {
		if len(r.out) != 0 || len(r.updating) != 0 {
			t.Fatalf("%s: the plan rolls nothing while Instances %v are out and %v carry an open roll\n%s", when, r.out, r.updating, w.picture())
		}
		return 0
	}
	if int(selection.PriorUnavailInFlight) != len(r.updating) {
		t.Fatalf("%s: the plan counts %d Instance(s) in flight, the rows carry %d open roll(s) %v\n%s", when, selection.PriorUnavailInFlight, len(r.updating), r.updating, w.picture())
	}
	if len(selection.NotServingOutsideRoll) != 0 || len(selection.RolledNotServing) != 0 {
		t.Fatalf("%s: the plan counts Instances %v down beside the roll and %v on the target not serving; every Instance out is under an open row\n%s",
			when, selection.NotServingOutsideRoll, selection.RolledNotServing, w.picture())
	}
	for _, idx := range r.out {
		if !slices.Contains(r.updating, idx) {
			t.Fatalf("%s: Instance %d is out of rotation and its row carries no open roll\n%s", when, idx, w.picture())
		}
	}
	return len(r.out)
}

// TestRestartMidInPlaceRoll_ARestartBeforeTheKubeletClearsReadyStartsNoThird
// is the moment a cluster's whole-second times cannot show. Six pods roll
// two at a time. The manager turns the gates of pods 0 and 1 off and
// stops; the kubelet has not cleared Ready on either pod yet, so both
// still read Ready. The next manager counts both by their rows and starts
// no third Instance, on its first pass or its second.
//
// Cells: instance/Update/InPlace/ctrl.crash/before
func TestRestartMidInPlaceRoll_ARestartBeforeTheKubeletClearsReadyStartsNoThird(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the old manager's last pass")
	for idx, pods := range w.podsByInstance() {
		if idx > 1 {
			continue
		}
		if len(pods) != 1 || !podreadiness.IsPodReady(pods[0]) || podreadiness.IsServing(pods[0]) {
			t.Fatalf("Instance %d: want its pod still Ready with the gate off before the kubelet runs\n%s", idx, w.picture())
		}
	}
	if selection := w.selection(); selection == nil || selection.PriorUnavailInFlight != 2 || selection.UnavailBudget != 2 {
		t.Fatalf("the new manager's plan = %+v, want two Instances in flight against a budget of two", selection)
	}
	w.h.clk.Step(restartRollShortWait)
	for pass := 1; pass <= 2; pass++ {
		w.pass(nil, nil)
		requireOut(t, w, w.check(), []int32{0, 1}, fmt.Sprintf("after pass %d of the new manager", pass))
	}
	if len(w.findings) != 0 {
		t.Fatalf("findings: %v", w.findings)
	}
}

// TestRestartMidInPlaceRoll_AStartWhoseRowWriteIsRefusedTakesNoPodOut
// holds the order of a start's two writes: the row first, the gate after.
// The apiserver refuses the status write of Instance 0; the pass fails
// there, no pod is written, and no gate is off. A manager that dies
// between the two writes therefore always leaves the row behind, and a row
// is what the next manager counts.
//
// Cells: instance/Ready/spec.revision/boundary@T-ready-inplace
func TestRestartMidInPlaceRoll_AStartWhoseRowWriteIsRefusedTakesNoPodOut(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	versions := map[string]string{}
	for _, pods := range w.podsByInstance() {
		for _, pod := range pods {
			versions[pod.Name] = pod.ResourceVersion
		}
	}
	w.h.mutateErr = map[int32]error{0: errors.New("the apiserver refuses the status write")}
	w.pass(nil, nil)
	if w.passErr == nil {
		t.Fatalf("the pass returned no error; want it to fail on the refused status write")
	}
	requireOut(t, w, w.read(), nil, "after the refused start")
	for _, pods := range w.podsByInstance() {
		for _, pod := range pods {
			if pod.ResourceVersion != versions[pod.Name] {
				t.Fatalf("pod %s was written by the pass whose row write was refused", pod.Name)
			}
		}
	}
	w.h.mutateErr = nil
	w.pass(nil, nil)
	requireOut(t, w, w.read(), []int32{0, 1}, "once the apiserver takes the write")
}

// TestRestartMidInPlaceRoll_AvailableCountsOnlyThePodsThatServeWhileTwoAreOut
// reads the counters the replica publishes while two of six pods are out.
// The headless Service lists every live pod as Ready, the two with the
// gate off included. Right after the gates go off the kubelet has not
// cleared Ready yet, so the published Available count still reads six
// while the Serving count reads four. Once the kubelet has cleared Ready
// both read four: a pod counts Available only while its own Ready
// condition is true. The budget reads neither counter: the two rows hold
// the two slots from the first write on.
//
// Cells: instance/Update/InPlace/ctrl.crash/before
func TestRestartMidInPlaceRoll_AvailableCountsOnlyThePodsThatServeWhileTwoAreOut(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the pass that turns the gates off")
	requirePublished(t, w, 6, 6, 4, "before the kubelet clears Ready")
	w.kubelet()
	w.endpoints()
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the next manager's first pass")
	requirePublished(t, w, 6, 4, 4, "once the kubelet has cleared Ready")
}

// requirePublished holds the counters the last pass published, summed
// over the rows: pods, Available pods and Serving pods.
func requirePublished(t *testing.T, w *restartRollWorld, wantPods, wantAvailable, wantServing int32, when string) {
	t.Helper()
	var pods, available, serving int32
	for _, row := range w.h.irStatuses() {
		pods, available, serving = pods+row.PodCount, available+row.AvailablePodCount, serving+row.ServingPodCount
	}
	if pods != wantPods || available != wantAvailable || serving != wantServing {
		t.Fatalf("%s the replica publishes %d pods, %d available, %d serving; want %d, %d and %d\n%s", when, pods, available, serving, wantPods, wantAvailable, wantServing, w.picture())
	}
}

// TestRestartMidInPlaceRoll_AWriteInFlightAtTheRestartStartsNothingOverTheBudget
// is the Lease taken while the old manager's last write is still on the
// wire. The old manager dies sending the row write that starts Instance 1.
// The new manager reads Instance 0 in flight and starts Instance 1 itself.
// The old write then reaches the apiserver, which refuses it: the replica
// has moved since the stopped manager read it. Two Instances are out, never
// three, and the roll completes.
//
// Cells: instance/Update/InPlace/ctrl.crash/before
func TestRestartMidInPlaceRoll_AWriteInFlightAtTheRestartStartsNothingOverTheBudget(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	var sent func() error
	if !w.pass(&passCut{left: 2}, &sent) || sent == nil {
		t.Fatalf("the old manager's pass was not cut with a write in flight")
	}
	requireOut(t, w, w.check(), []int32{0}, "after the two writes that landed")
	w.h.clk.Step(restartRollShortWait)
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the new manager's first pass")
	if err := sent(); !apierrors.IsConflict(err) {
		t.Fatalf("the write in flight returned %v; want the apiserver to refuse it with a conflict", err)
	}
	requireOut(t, w, w.check(), []int32{0, 1}, "after the write in flight arrived")
	w.playOut(1)
	if len(w.findings) != 0 {
		t.Fatalf("findings: %v", w.findings)
	}
}

// playUntil runs the plain roll, a pass and then the node, until done
// reports true.
func (w *restartRollWorld) playUntil(done func() bool, what string) {
	w.t.Helper()
	for tick := 0; !done(); tick++ {
		if tick >= restartRollTicksPerInstance*int(w.shape.instances) {
			w.t.Fatalf("the plain roll never reaches the moment %s\n%s", what, w.picture())
		}
		w.pass(nil, nil)
		w.h.clk.Step(restartRollPassGap)
		w.kubelet()
		w.endpoints()
	}
}

// firstTwoFinished reports whether Instances 0 and 1 are settled on
// version 2.
func (w *restartRollWorld) firstTwoFinished() bool {
	rows := w.h.irStatuses()
	return len(rows) > 1 && w.settled(rows[0]) && w.settled(rows[1])
}

// nextTwoOpen reports whether Instances 0 and 1 are settled on version 2
// and the rows of Instances 2 and 3, and no other, carry an open roll.
func (w *restartRollWorld) nextTwoOpen() bool {
	return w.firstTwoFinished() && slices.Equal(w.read().updating, []int32{2, 3})
}

// podsOf returns the one live pod of each Instance named.
func (w *restartRollWorld) podsOf(instances ...int32) map[int32]ktypes.UID {
	w.t.Helper()
	byInstance := w.podsByInstance()
	pods := map[int32]ktypes.UID{}
	for _, idx := range instances {
		var live []*corev1.Pod
		for _, pod := range byInstance[idx] {
			if pod.DeletionTimestamp == nil {
				live = append(live, pod)
			}
		}
		if len(live) != 1 {
			w.t.Fatalf("Instance %d has %d live pods, want one\n%s", idx, len(live), w.picture())
		}
		pods[idx] = live[0].UID
	}
	return pods
}

// gone lists the Instances of pods whose pod is no longer live.
func (w *restartRollWorld) gone(pods map[int32]ktypes.UID) []int32 {
	live := map[ktypes.UID]bool{}
	for _, list := range w.podsByInstance() {
		for _, pod := range list {
			if pod.DeletionTimestamp == nil {
				live[pod.UID] = true
			}
		}
	}
	var out []int32
	for idx, uid := range pods {
		if !live[uid] {
			out = append(out, idx)
		}
	}
	slices.Sort(out)
	return out
}

// restartRollSpread is the widest reading a run of steps showed: the most
// Instances out of rotation, with the gate off and with an open roll, and
// the most live pods.
type restartRollSpread struct {
	out, gateOff, updating []int32
	pods                   int
}

// see widens the spread by the world as it is.
func (s *restartRollSpread) see(w *restartRollWorld) {
	byInstance := w.podsByInstance()
	r := w.readOf(byInstance, w.h.irStatuses())
	if len(r.out) > len(s.out) {
		s.out = r.out
	}
	if len(r.gateOff) > len(s.gateOff) {
		s.gateOff = r.gateOff
	}
	if len(r.updating) > len(s.updating) {
		s.updating = r.updating
	}
	live := 0
	for _, pods := range byInstance {
		for _, pod := range pods {
			if pod.DeletionTimestamp == nil {
				live++
			}
		}
	}
	s.pods = max(s.pods, live)
}

// playRounds runs rounds of the node and one pass, and widens spread after
// every step.
func (w *restartRollWorld) playRounds(rounds int, spread *restartRollSpread) {
	for round := 0; round < rounds; round++ {
		w.h.clk.Step(restartRollPassGap)
		w.kubelet()
		w.endpoints()
		spread.see(w)
		w.pass(nil, nil)
		spread.see(w)
	}
}

const (
	// restartRollPassesBehind is how many passes in a row read the older
	// picture where a test keeps the manager's cache behind.
	restartRollPassesBehind = 3
	// restartRollRoundsAfter is how many rounds of the node and a pass the
	// tests of the other strategies play after the pass on the older
	// picture.
	restartRollRoundsAfter = 8
)

// requireFindings holds the classes the steps since the last restore
// broke, each by the first line of its picture, to the ones named.
func requireFindings(t *testing.T, w *restartRollWorld, want map[string]string, when string) {
	t.Helper()
	got := map[string]string{}
	for class, picture := range w.findings {
		got[class], _, _ = strings.Cut(picture, "\n")
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s the model read %d class(es), want %d:\n got: %q\nwant: %q\n%v", when, len(got), len(want), got, want, w.findings)
	}
}

// requireRollEvents holds the roll's events to the starts and the
// completions named.
func requireRollEvents(t *testing.T, w *restartRollWorld, wantStarted, wantCompleted int, why string) {
	t.Helper()
	started, completed := w.h.eventCount(workloadtypes.EventReasonInPlaceUpdateStarted), w.h.eventCount(workloadtypes.EventReasonInPlaceUpdateCompleted)
	if started != wantStarted || completed != wantCompleted {
		t.Errorf("the roll recorded %d start(s) and %d completion(s), want %d and %d: %s", started, completed, wantStarted, wantCompleted, why)
	}
}

// requireWrites holds the writes a run of passes sent to the number named.
func requireWrites(t *testing.T, got, want int, why string) {
	t.Helper()
	if got != want {
		t.Errorf("the passes sent %d write(s), want %d: %s", got, want, why)
	}
}

// requireGone holds the Instances that lost the pod they had to the ones
// named.
func requireGone(t *testing.T, w *restartRollWorld, pods map[int32]ktypes.UID, want []int32, why string) {
	t.Helper()
	if got := w.gone(pods); !slices.Equal(got, want) {
		t.Errorf("Instances %v lost the pod they had, want %v: %s\n%s", got, want, why, w.picture())
	}
}

// waitsOnAnOldCopy is the hold a pass reports when it leaves Instance idx
// as it is because its copy of the Instance's row is older than the row.
func (w *restartRollWorld) waitsOnAnOldCopy(idx int32) workloadtypes.RolloutHold {
	return workloadtypes.RolloutHold{
		Gate:   workloadtypes.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("update to %s waits at Instance %d: the controller's copy of the Instance's status is older than the cluster's, and the controller reads the status again before it goes on", w.h.target.Name, idx),
		Target: w.h.target.Name,
	}
}

func (w *restartRollWorld) waitsForTwoStops(idx int32) workloadtypes.RolloutHold {
	return workloadtypes.RolloutHold{
		Gate:   workloadtypes.RolloutHoldGateBudget,
		Reason: fmt.Sprintf("Instance %d waits to update. Starting it would exceed maxUnavailable (2 in use, limit 2).", idx),
		Target: w.h.target.Name,
	}
}

// requireHold requires the hold the last pass reported to be the one
// named.
func requireHold(t *testing.T, w *restartRollWorld, want workloadtypes.RolloutHold, when string) {
	t.Helper()
	if hold := w.h.hold; hold == nil || *hold != want {
		t.Errorf("%s the pass reported the hold %+v, want %+v", when, hold, want)
	}
}

// Six pods roll two at a time. Three passes read all six on version 1
// after pods 0 and 1 have finished. Each waits for the updates on 2 and 3.
//
// Cells: instance/Update/InPlace/ctrl.staleRead/before, instance/Ready/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_AFirstPassOnRowsAndPodsFromThePush(t *testing.T) {
	for _, shape := range []restartRollShape{restartRollStory, {instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategyInPlaceOnly, policy: workloadtypes.RestartPolicyNone}} {
		t.Run(shape.String(), func(t *testing.T) {
			w := newRestartRollWorld(t, shape)
			atThePush := w.observe()
			w.playUntil(func() bool { return slices.Equal(w.read().gateOff, []int32{2, 3}) }, "at which pods 2 and 3 are out")
			requireOut(t, w, w.check(), []int32{2, 3}, "before the restart")
			writes := 0
			for pass := 1; pass <= restartRollPassesBehind; pass++ {
				w.behind = &atThePush
				writes += w.countedPass()
				when := fmt.Sprintf("after pass %d on the picture from the push", pass)
				requireOut(t, w, w.check(), []int32{2, 3}, when)
				requireHold(t, w, w.waitsForTwoStops(0), when)
			}
			requireFindings(t, w, nil, "over the passes on the picture from the push")
			requireWrites(t, writes, 0, "every start those passes admitted is refused and keeps its slot")
			w.playOut(0)
			requireFindings(t, w, nil, "to the end of the roll")
			requireRollEvents(t, w, 6, 6, "one of each per Instance")
		})
	}
}

// TestRestartMidInPlaceRoll_APassFromThePushWhileNoPodIsOut is the same
// older picture at the moment no pod is out: pods 0 and 1 have just
// finished on version 2, and the pass that starts pods 2 and 3 has not
// run. A pass that reads the rows and the pods from the push admits
// Instances 0 and 1 into the two slots of the budget. Both starts are
// refused, and each keeps its slot for the pass: the pass starts no other
// Instance in their place, writes nothing, and reports why as the roll's
// hold. The next pass reads the cluster as it is and starts Instances 2
// and 3.
//
// Cells: instance/Ready/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_APassFromThePushWhileNoPodIsOut(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	atThePush := w.observe()
	w.playUntil(w.firstTwoFinished, "at which pods 0 and 1 have finished")
	requireOut(t, w, w.check(), nil, "once pods 0 and 1 have finished")
	w.behind = &atThePush
	writes := w.countedPass()
	requireOut(t, w, w.check(), nil, "after the pass on the picture from the push")
	requireFindings(t, w, nil, "over the pass on the picture from the push")
	requireWrites(t, writes, 0, "both starts the pass admitted are refused and keep their slots")
	requireHold(t, w, w.waitsOnAnOldCopy(0), "after the pass on the picture from the push")
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{2, 3}, "after the next pass, which reads the cluster as it is")
	w.playOut(0)
	requireFindings(t, w, nil, "to the end of the roll")
	requireRollEvents(t, w, 6, 6, "one of each per Instance")
}

// TestRestartMidInPlaceRoll_APassOneWriteBehindAPromote needs no restart.
// One pass promotes pods 0 and 1 onto version 2. The next pass starts
// before its cache shows that write and still reads both rows mid-roll. It
// finds the live rows finished and stops there: it opens neither Instance
// again, writes nothing, and reports why as the roll's hold. The roll
// records one start and one completion per Instance.
//
// Cells: instance/Update/InPlace/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_APassOneWriteBehindAPromote(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	var beforeThePromote restartRollObservation
	for tick := 0; !w.firstTwoFinished(); tick++ {
		if tick >= restartRollTicksPerInstance*int(w.shape.instances) {
			t.Fatalf("Instances 0 and 1 never finish\n%s", w.picture())
		}
		w.kubelet()
		w.endpoints()
		beforeThePromote = w.observe()
		w.pass(nil, nil)
		w.h.clk.Step(restartRollPassGap)
	}
	w.check()
	w.behind = &restartRollObservation{rows: beforeThePromote.rows}
	writes := w.countedPass()
	w.check()
	requireFindings(t, w, nil, "after the pass one write behind the promote")
	requireWrites(t, writes, 0, "the pass finds both rows finished and leaves them")
	requireHold(t, w, w.waitsOnAnOldCopy(0), "after the pass one write behind the promote")
	w.playOut(0)
	requireFindings(t, w, nil, "to the end of the roll")
	requireRollEvents(t, w, 6, 6, "one of each per Instance")
}

// TestRestartMidInPlaceRoll_APassOneWriteBehindAStart needs no restart
// either. One pass starts Instances 0 and 1. The next pass starts before
// its cache shows those two writes and still reads both rows at rest. It
// finds both live rows rolling and goes on with them. It starts no third
// Instance and records no second start: the roll's events show one start
// and one completion per Instance.
//
// Cells: instance/Update/InPlace/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_APassOneWriteBehindAStart(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	beforeTheStart := w.observe()
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the pass that starts the first two")
	requireRollEvents(t, w, 2, 0, "one start for each of the two Instances out")
	w.behind = &restartRollObservation{rows: beforeTheStart.rows}
	w.pass(nil, nil)
	requireOut(t, w, w.check(), []int32{0, 1}, "after the pass one write behind the two starts")
	requireRollEvents(t, w, 2, 0, "the pass behind the two starts records neither again")
	w.playOut(0)
	requireFindings(t, w, nil, "to the end of the roll")
	requireRollEvents(t, w, 6, 6, "one of each per Instance")
}

func TestRestartRoll_APartitionEditCountsTheStopsAlreadyOpen(t *testing.T) {
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyRecreatePod} {
		check := func(t *testing.T, instanceWriter bool) {
			t.Helper()
			w := newRestartRollWorld(t, restartRollShape{instances: 6, budget: 2, strategy: strategy, policy: workloadtypes.RestartPolicyRecreateInstance})
			w.instanceWriter = instanceWriter
			before := w.observe()
			w.pass(nil, nil)
			want := []int32{0, 1}
			requireOut(t, w, w.read(), want, "after the first two starts")

			// The new partition lets the pass pick Instances 2 and 3. Its cached
			// rows and pods still show all six serving version 1.
			partition := int32(2)
			w.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
			w.behind = &before
			writes := w.countedPass()
			requireOut(t, w, w.read(), want, "after the partition edit with two stops already open")
			requireWrites(t, writes, 0, "the two open updates use both slots")
			requireHold(t, w, w.waitsForTwoStops(2), "while Instances 0 and 1 are updating")
			if w.passErr != nil {
				t.Fatal(w.passErr)
			}
			w.h.desired.Pacing = nil
			w.playUntil(w.complete, "when all six Instances serve version 2")
		}
		t.Run(string(strategy), func(t *testing.T) { check(t, false) })
		t.Run(string(strategy)+"-with-instance-writer", func(t *testing.T) { check(t, true) })
	}
}

func TestRestartRoll_AnOpenUpdateAndItsUnreadyPodUseOnePlace(t *testing.T) {
	shape := restartRollStory
	shape.budget = 1
	w := newRestartRollWorld(t, shape)
	before := w.observe()
	w.pass(nil, nil)
	requireOut(t, w, w.read(), []int32{0}, "before raising the limit")

	// The pod list shows Instance 0 out. Its cached row still shows version 1.
	limit := intstr.FromInt32(2)
	w.h.desired.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &limit
	w.shape.budget = limit.IntVal
	partition := int32(2)
	w.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
	w.behind = &restartRollObservation{rows: before.rows}
	w.pass(nil, nil)
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	requireOut(t, w, w.read(), []int32{0, 2}, "Instance 2 can use the second place")
	w.h.desired.Pacing = nil
	w.playUntil(w.complete, "when all six Instances serve version 2")
}

func TestRestartRoll_AnUnreadyPeerAndAnOpenUpdateUseBothPlaces(t *testing.T) {
	w := newRestartRollWorld(t, restartRollStory)
	partition := int32(2)
	w.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
	w.h.nodeControllerMarksNotReady(w.h.podsOf(1)[0])
	before := w.observe()
	w.pass(nil, nil)
	requireOut(t, w, w.read(), []int32{2}, "with Instance 1 unready before the first start")

	// The cache shows the unready pod of Instance 1. It predates the
	// update on Instance 2, and the new partition puts Instance 3 next.
	partition = 3
	w.behind = &before
	writes := w.countedPass()
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	got := w.read()
	requireOut(t, w, got, []int32{2}, "the open update keeps its place")
	if !slices.Equal(got.out, []int32{1, 2}) {
		t.Fatalf("Instances %v are out of service, want [1 2]", got.out)
	}
	requireWrites(t, writes, 0, "the unready peer uses the other place")
	requireHold(t, w, w.waitsForTwoStops(3), "while Instances 1 and 2 are out")
	w.h.desired.Pacing = nil
	w.playUntil(w.complete, "when all six Instances serve version 2")
}

// TestRestartMidInPlaceRoll_AFirstPassOnAnOlderPodList is the restart with
// the rows read as they are and only the pod list behind. Pods 0 and 1
// have finished on version 2 and pods 2 and 3 are out. The new manager's
// pod list still shows pods 0 and 1 with version 1's label: mid-roll with
// the gate off in one picture, serving at the push in the other. Beside
// rows that read finished on version 2, such a pod looks like a leftover
// of a revision the Instance has left, which the cleanup takes out of
// rotation and deletes. The cleanup reads each pod live first, finds it on
// version 2, and leaves it: no pod is deleted, pods 2 and 3 stay the only
// two out, and the roll ends.
//
// Cells: instance/Ready/ctrl.staleRead/before
func TestRestartMidInPlaceRoll_AFirstPassOnAnOlderPodList(t *testing.T) {
	for _, picture := range []string{"the pods at the push", "the pods mid-roll"} {
		t.Run(picture, func(t *testing.T) {
			w := newRestartRollWorld(t, restartRollStory)
			older := w.observe()
			w.pass(nil, nil)
			w.h.clk.Step(restartRollPassGap)
			w.kubelet()
			w.endpoints()
			if picture == "the pods mid-roll" {
				older = w.observe()
			}
			w.playUntil(func() bool { return slices.Equal(w.read().gateOff, []int32{2, 3}) }, "at which pods 2 and 3 are out")
			requireOut(t, w, w.check(), []int32{2, 3}, "before the restart")
			finished := w.podsOf(0, 1)
			w.behind = &restartRollObservation{pods: older.pods}
			w.pass(nil, nil)
			requireOut(t, w, w.check(), []int32{2, 3}, "after the first pass on the older pod list")
			w.playOut(0)
			requireFindings(t, w, nil, "to the end of the roll")
			requireGone(t, w, finished, nil, "the cleanup leaves the pods of the finished Instances")
			requireRollEvents(t, w, 6, 6, "one of each per Instance")
		})
	}
}

// Instances 2 and 3 use both places in the rollout. A manager whose cache
// shows all six on version 1 must leave both finished pods in service.
func TestRestartMidRecreateRoll_AFirstPassOnRowsAndPodsFromThePush(t *testing.T) {
	w := newRestartRollWorld(t, restartRollShape{instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyRecreateInstance})
	atThePush := w.observe()
	w.playUntil(w.nextTwoOpen, "at which Instances 0 and 1 have finished and 2 and 3 are open")
	finished := w.podsOf(0, 1)
	w.behind = &atThePush
	writes := w.countedPass()
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	requireWrites(t, writes, 0, "the live updates use both slots")
	requireHold(t, w, w.waitsForTwoStops(0), "after the pass on the picture from the push")
	spread := &restartRollSpread{}
	spread.see(w)
	w.playRounds(restartRollRoundsAfter, spread)
	if want := []int32{2, 3}; !slices.Equal(spread.updating, want) {
		t.Errorf("the most open rolls at once are on Instances %v, want %v", spread.updating, want)
	}
	if want := []int32{2, 3}; !slices.Equal(spread.out, want) {
		t.Errorf("the most Instances out of rotation at once are %v, want %v", spread.out, want)
	}
	w.playUntil(w.complete, "when all six Instances serve version 2")
	requireGone(t, w, finished, nil, "the pods that finished the update keep serving")
	if spread.pods != 6 {
		t.Errorf("the most live pods at once are %d, want 6: a recreate adds no pod", spread.pods)
	}
}

// TestRestartMidSurgeRoll_AFirstPassOnRowsAndPodsFromThePush hands the
// older picture to a SurgeThenDrain roll, which brings a new pod up beside
// each old one and then removes the old one. Six pods roll with two extra
// pods at a time. Pods 0 and 1 have finished and the new pods of 2 and 3
// are coming up when the new manager's first pass reads the rows and the
// pods from the push.
//
// The readings below hold what the engine does with that picture, past
// the budget: the surge entry opens a new attempt on the live row
// without comparing it with the pass's copy. The pass surges the finished
// Instances 0 and 1 again. Ten pods are live for six Instances at a surge
// budget of 2, and both finished pods are replaced. No Instance leaves
// rotation.
func TestRestartMidSurgeRoll_AFirstPassOnRowsAndPodsFromThePush(t *testing.T) {
	w := newRestartRollWorld(t, restartRollShape{instances: 6, budget: 2, strategy: workloadtypes.UpdateStrategySurgeThenDrain, policy: workloadtypes.RestartPolicyRecreateInstance})
	atThePush := w.observe()
	w.playUntil(w.nextTwoOpen, "at which Instances 0 and 1 have finished and 2 and 3 are open")
	finished := w.podsOf(0, 1)
	w.behind = &atThePush
	w.pass(nil, nil)
	spread := &restartRollSpread{}
	spread.see(w)
	w.playRounds(restartRollRoundsAfter, spread)
	// Four extra pods are live at a surge budget of 2.
	if spread.pods != 10 {
		t.Errorf("the most live pods at once are %d, want 10: the pass surges the finished Instances 0 and 1 again", spread.pods)
	}
	// Four rows carry an open roll at a budget of 2.
	if want := []int32{0, 1, 2, 3}; !slices.Equal(spread.updating, want) {
		t.Errorf("the most open rolls at once are on Instances %v, want %v", spread.updating, want)
	}
	// Both pods the finished Instances served with are replaced.
	requireGone(t, w, finished, []int32{0, 1}, "the second surge replaces the pods of the finished Instances 0 and 1")
	if len(spread.out) != 0 {
		t.Errorf("Instances %v left rotation, want none: a surge keeps the old pod serving until the new one does", spread.out)
	}
}

func TestRestartRoll_PodReadinessAfterItsUpdateFinishes(t *testing.T) {
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyRecreatePod} {
		t.Run(string(strategy)+"/unready", func(t *testing.T) { checkFinishedPod(t, strategy, true) })
		t.Run(string(strategy)+"/serving", func(t *testing.T) { checkFinishedPod(t, strategy, false) })
	}
}

func checkFinishedPod(t *testing.T, strategy workloadtypes.UpdateStrategyType, loseReadiness bool) {
	t.Helper()
	shape := restartRollStory
	shape.strategy = strategy
	w := newRestartRollWorld(t, shape)
	partition := int32(5)
	w.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
	w.pass(nil, nil)
	requireOut(t, w, w.read(), []int32{5}, "while Instance 5 updates")
	whileUpdating := w.observe()
	w.playUntil(func() bool { return w.settled(w.h.irStatuses()[5]) }, "when Instance 5 serves version 2")

	if loseReadiness {
		w.h.failReadiness(5, "")
	}
	w.kubelet()
	w.endpoints()
	beforeNextStart := w.observe()
	partition = 4
	w.pass(nil, nil)
	wantOut := []int32{4}
	if loseReadiness {
		wantOut = append(wantOut, 5)
	}
	if got := w.read().out; !slices.Equal(got, wantOut) {
		t.Fatalf("Instances %v are out of service after the first start, want %v", got, wantOut)
	}

	// The pods reflect the readiness of 5. The older rows still show
	// 5 updating and miss the start on 4.
	partition = 3
	w.behind = &restartRollObservation{rows: whileUpdating.rows, pods: beforeNextStart.pods}
	w.pass(nil, nil)
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	got := w.read()
	wantUpdates := []int32{4}
	if !loseReadiness {
		wantUpdates = []int32{3, 4}
		wantOut = wantUpdates
	}
	if !slices.Equal(got.out, wantOut) || !slices.Equal(got.updating, wantUpdates) {
		t.Fatalf("Instances %v are out with updates on %v, want %v out with updates on %v", got.out, got.updating, wantOut, wantUpdates)
	}
	w.h.restoreReadiness(5, "")
	w.h.desired.Pacing = nil
	w.playUntil(w.complete, "when all six Instances serve version 2")
}

// A failed update can join the partition before the next manager sees the failure.
// Its instance still uses one place when the live replica records another start.
func TestRestartRoll_APartitionCountsAFailedUpdateAfterARestart(t *testing.T) {
	for _, tc := range []struct {
		name             string
		rowsDuringUpdate bool
		podsBeforeUpdate bool
	}{
		{name: "before the first start"},
		{name: "during the first update", rowsDuringUpdate: true},
		{name: "rows and pods before the first start", podsBeforeUpdate: true},
		{name: "rows during the update and pods before the start", rowsDuringUpdate: true, podsBeforeUpdate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkHeldFailureAtRestart(t, tc.rowsDuringUpdate, tc.podsBeforeUpdate)
		})
	}
}

func checkHeldFailureAtRestart(t *testing.T, rowsDuringUpdate, podsBeforeUpdate bool) {
	t.Helper()
	w := newRestartRollWorld(t, restartRollShape{
		instances: 4, budget: 1, strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyNone,
	})
	w.h.setTarget(w.h.revBad, badImage)
	atStart := w.observe()
	rowsSeen := atStart.rows
	w.pass(nil, nil)
	requireOut(t, w, w.read(), []int32{0}, "while the first replacement is starting")
	if rowsDuringUpdate {
		rowsSeen = w.observe().rows
	}
	w.h.driveToHeld()
	w.h.badImageHeals = true
	removeRetryBlock(w.h, w.h.target.Name)
	partition := int32(1)
	w.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
	limit := intstr.FromInt32(2)
	w.h.desired.Lifecycle.UpdateStrategy.RollingUpdate.MaxUnavailable = &limit
	w.shape.budget = 2
	podsSeen := w.observe().pods
	if podsBeforeUpdate {
		podsSeen = atStart.pods
	}
	w.pass(nil, nil)
	rows := w.h.irStatuses()
	if rows[0].Phase != workloadtypes.InstancePhaseFailed || rows[1].Phase != workloadtypes.InstancePhaseUpdating {
		t.Fatalf("instance 0 must have failed and instance 1 must be updating: %s", w.picture())
	}
	want := []int32{0, 1}
	if got := w.read().out; !slices.Equal(got, want) {
		t.Fatalf("before the restart, instances %v are out of service, want %v", got, want)
	}

	partition = 2
	w.behind = &restartRollObservation{rows: rowsSeen, pods: podsSeen}
	w.pass(nil, nil)
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	if got := w.read().out; !slices.Equal(got, want) {
		t.Fatalf("after the restart, instances %v are out of service, want %v at a limit of 2", got, want)
	}
}

func TestRestartRoll_ARecoveredPeerWaitsForAHeldRebuild(t *testing.T) {
	for _, tc := range []struct {
		name             string
		oldPods          bool
		leavePeerUnready bool
		waitForReady     bool
	}{
		{name: "the cache saw both pods unready"},
		{name: "the cache saw the original serving pod", oldPods: true},
		{name: "the peer still needs an update", leavePeerUnready: true},
		{name: "the rebuilt pod just became ready", oldPods: true, waitForReady: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newRestartRollWorld(t, restartRollShape{
				instances: 2, budget: 1, strategy: workloadtypes.UpdateStrategyRecreatePod, policy: workloadtypes.RestartPolicyNone,
			})
			seen := observeUnreadyPeer(t, w)
			w.h.restoreReadiness(1, "")
			w.kubelet()
			w.endpoints()
			startHeldRebuild(t, w)
			if !tc.oldPods {
				seen = observeUnreadyPeer(t, w)
				if !tc.leavePeerUnready {
					w.h.restoreReadiness(1, "")
				}
			}
			if tc.waitForReady {
				waitForRebuiltPod(t, w)
			}
			w.kubelet()
			w.endpoints()
			want := []int32{0}
			if tc.leavePeerUnready {
				want = []int32{0, 1}
			} else if tc.waitForReady {
				want = nil
			}
			if out := w.read().out; !slices.Equal(out, want) {
				t.Fatalf("before the restart, instances %v are unavailable, want %v", out, want)
			}
			restartWithPeerObservation(t, w, &seen, tc.leavePeerUnready)
			if !tc.leavePeerUnready {
				if out := w.read().out; !slices.Equal(out, want) {
					t.Fatalf("while the held pod recovers, instances %v are unavailable, want %v", out, want)
				}
			}
			if tc.waitForReady {
				w.h.clk.Step(w.h.stuckGrace)
				restartWithPeerObservation(t, w, &seen, true)
			}
		})
	}
}

func observeUnreadyPeer(t *testing.T, w *restartRollWorld) restartRollObservation {
	t.Helper()
	w.h.failReadiness(1, "")
	w.kubelet()
	w.endpoints()
	if !slices.Contains(w.read().out, 1) {
		t.Fatal("instance 1 must be unready when the manager reads its pods")
	}
	return w.observe()
}

func startHeldRebuild(t *testing.T, w *restartRollWorld) {
	t.Helper()
	h := w.h
	h.stepCap = time.Second
	h.setTarget(h.revBad, badImage)
	if !h.run(120, func() bool { return h.irStatuses()[0].Phase == workloadtypes.InstancePhaseFailed }) {
		t.Fatalf("instance 0 did not fail its update: %s", w.picture())
	}
	h.setTarget(h.revFixed, fixedImage)
	partition := int32(1)
	h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: &partition}
	if !h.run(20, func() bool {
		row := h.irStatuses()[0]
		pods := h.podsOf(0)
		return row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationCreate &&
			row.Operation.TargetRevision == h.revV1.Name && row.RunningRevision == h.revV1.Name &&
			len(pods) == 1 && pods[0].Spec.Containers[0].Image == goodImage
	}) {
		t.Fatalf("instance 0 did not start rebuilding version 1: %s", w.picture())
	}
	h.failReadiness(0, "")
}

func waitForRebuiltPod(t *testing.T, w *restartRollWorld) {
	t.Helper()
	w.h.restoreReadiness(0, "")
	if !w.h.run(20, func() bool {
		row := w.h.irStatuses()[0]
		return row.Phase == workloadtypes.InstancePhaseReady && row.Operation == nil && row.RunningRevision == w.h.revV1.Name
	}) {
		t.Fatalf("instance 0 did not finish rebuilding version 1: %s", w.picture())
	}
}

func restartWithPeerObservation(t *testing.T, w *restartRollWorld, seen *restartRollObservation, wantStart bool) {
	t.Helper()
	w.behind = seen
	w.pass(nil, nil)
	if w.passErr != nil {
		t.Fatal(w.passErr)
	}
	row := w.h.irStatuses()[1]
	if started := row.Operation != nil && row.Operation.Type == workloadtypes.InstanceOperationUpdate; started != wantStart {
		t.Fatalf("instance 1 started its update = %t, want %t: %s", started, wantStart, w.picture())
	}
}

// Replacing lost instances while two components roll out together.

// This file drives the production engine of a prefill/decode service
// through the loss of a node under an open roll and reads what the repair
// of the lost Instances does to the version mix the coordination gates
// keep. The shared scaleWorld supplies one
// workload.Reconcile loop per Component on the recovery harness, the
// coordination gates wired between the Components the way the replica
// adapter wires them, the follower count of a scaling policy and the
// partition a canary step projects, all from production code.
//
// The rule under test. An Instance that loses every pod while a roll is
// open is handed to the roll (ops/restart.go:RepairYieldsToTarget), its
// row is written Pending in the pass after the loss (plan_decision.go:
// planUnbackedDemotions) and the Create pass builds it at the target in
// the next pass with no coordination gate and no budget asked
// (ops/create.go:createRevision), under SurgeThenDrain and RecreatePod
// alike. An Instance whose pods are still listed but serve nothing (a node
// that stopped reporting, a gang short of a member) is the update pass's:
// its start skips the coordination gate (plan_decision.go:
// skipsCoordinationGate reads the row outside the gate's serving count;
// pass_update.go:updateAdmission.admit skips the consult on
// CoordGateExempt) and answers to the Component's own budget alone. Neither
// path reads the revision the rebuild targets or how many Instances were
// lost at once. A rebuild on the revision the Instance ran keeps the
// version mix; a rebuild on the new version is a roll step and moves it.
//
// The world's move is a lost node. The default scheduler spreads a
// service's pods, so one node holds about three or four pods of both
// sides; the gang scheduler packs them, so one node can end up holding most
// of one side (nine prefill pods of the 16:8 shape here and no decode pod). The model takes 1, 3, 9 and 16
// Instances of the prefill side, of the decode side, or of both sides in
// proportion; the node is deleted from the API with its kubelet stopped
// (every pod it held leaves the API at once), or it stops reporting (its
// pods stay out of rotation until the force-delete policy frees them), or,
// on gangs, it held one worker of each gang; the Instances it held are the
// lowest ones still on the old version, or in full mode the highest ones
// already promoted. Each loss lands at every moment of the roll (idle at
// the push, settling, rotating, draining, the last Instance, held on a
// spent retry schedule, a canary step) on every configuration of the scale
// model, and the roll is then played to its end. Seeded random runs mix a
// loss with the operator's moves.
//
// What fails the test. At every tick: a side above its own budget, read
// the way the engine charges it; a side with more Instances built than its
// surge budget allows above its count; and, under a ratio rule, the two
// sides' new-version shares further apart than the tolerance plus one
// step of the leading side, with the share the rebuilds added read apart
// from the share the gates admitted. At every settled state: the roll
// complete, or held where it stood held before the loss, with no two gates
// waiting on each other and no side standing still without a hold. A loss
// that leaves a retry schedule spent, a lost Instance never rebuilt, or a
// hold with no way out is a finding. The time from the loss until every
// lost Instance has a replacement pod, and until every one serves again,
// is read per loss and reported.
//
// OME_REPAIR_RATIO_HUNT=full widens the configurations, the moments, the
// losses and the random runs; OME_REPAIR_RATIO_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	repairRatioFullEnv = "OME_REPAIR_RATIO_HUNT"
	repairRatioOnlyEnv = "OME_REPAIR_RATIO_HUNT_ONLY"
)

// lossScope is the side or sides a lost node held pods of.
type lossScope uint8

const (
	lossPrefill   lossScope = iota // the node held prefill pods alone
	lossDecode                     // the node held decode pods alone
	lossBothSides                  // the node held pods of both sides, in the fleet's proportion
)

var lossScopeNames = [...]string{"prefill", "decode", "both sides"}

func (s lossScope) String() string { return lossScopeNames[s] }

// lossKind is how the pods the node held leave.
type lossKind uint8

const (
	lossGone       lossKind = iota // the node is deleted from the API with its kubelet stopped: every pod it held leaves the API at once
	lossUnreported                 // the node stops reporting: its pods stay, out of rotation, until the force-delete policy frees them
	lossMember                     // the node held one worker of each gang: each gang is short a member at once
)

var lossKindNames = [...]string{"node deleted", "node stopped reporting", "a worker of each gang gone"}

func (k lossKind) String() string { return lossKindNames[k] }

// lossPick is which Instances the node held.
type lossPick uint8

const (
	pickOldFirst lossPick = iota // the lowest Instances still on the old version, then promoted ones
	pickNewFirst                 // the highest promoted Instances, then old ones
)

var lossPickNames = [...]string{"old first", "promoted first"}

func (p lossPick) String() string { return lossPickNames[p] }

// repairLoss is one lost node: how many Instances it held, of which side
// or sides, which ones, and how their pods leave.
type repairLoss struct {
	scope lossScope
	count int32
	kind  lossKind
	pick  lossPick
}

func (l repairLoss) String() string {
	return fmt.Sprintf("%s under %d %s Instances, %s", l.kind, l.count, l.scope, l.pick)
}

// lossPart is the share of one loss that lands on one side.
type lossPart struct {
	side  int
	count int32
}

// repairRestore is how long a loss took to repair: ticks and clock from
// the loss until every lost Instance had a replacement pod, and until
// every one served again.
type repairRestore struct {
	loss          string
	builtTicks    int
	restoredTicks int
	restoredAfter time.Duration
}

// repairLead is the two sides' new-version shares at one tick: the moved
// and movable Instances of each, the gap between the shares and the gap
// the ratio rule allows, and how many Instances the rebuilds added to the
// leading side's share beyond what the gates admitted.
type repairLead struct {
	prefillMoved, prefillMovable, decodeMoved, decodeMovable int32
	step                                                     int32
	gap, allowed                                             float64
	rebuilt                                                  int32
}

// repairRatioModel runs the losses over one configuration of the scale
// world.
type repairRatioModel struct {
	w    *scaleWorld
	full bool
	// bound is the most ticks one play may take; budget the most ticks one
	// configuration may spend, the losses left past it counted as skipped
	// so a slower machine reads the same first losses.
	bound, budget int
	// lost is, per side, the Instances the play's loss took pods from;
	// startedAtLoss is, per side, the Instances that had moved toward the
	// target when the loss landed, so a rebuild on the new version can be
	// told from a start the gates admitted.
	lost          map[*scaleSide]map[int32]bool
	startedAtLoss map[*scaleSide]map[int32]bool
	// heldBefore is whether a side stood held on a spent retry schedule
	// when the loss landed: such a roll owes a held end.
	heldBefore bool
	// lossTick and lossAt are when the play's loss landed; builtTick and
	// restoredTick are the ticks after it when every lost Instance had a
	// replacement pod and when every one served again, -1 until then.
	lossTick                int
	lossAt                  time.Time
	builtTick, restoredTick int
	// lossNodes counts the nodes this model added, so each has its own name.
	lossNodes int
	// restores keeps the longest repair per loss text; worstLead the widest
	// gap the rebuilds opened and the play that opened it.
	restores      map[string]repairRestore
	worstLead     repairLead
	worstLeadPath string
	// waits counts, per hold gate, the ticks a lost Instance stood with no
	// replacement pod while its side named that hold.
	waits                 map[string]int
	probes, skipped, runs int
}

func newRepairRatioModel(w *scaleWorld, full bool) *repairRatioModel {
	budget := 5000
	if full {
		budget = 40000
	}
	return &repairRatioModel{w: w, full: full, bound: scaleTickBound(full), budget: budget,
		restores: map[string]repairRestore{}, waits: map[string]int{}}
}

// reset clears the play's loss.
func (m *repairRatioModel) reset() {
	m.lost = map[*scaleSide]map[int32]bool{}
	m.startedAtLoss = map[*scaleSide]map[int32]bool{}
	m.lossTick, m.builtTick, m.restoredTick = 0, -1, -1
	m.heldBefore = false
}

// moments are the moments a loss lands at: in bounded mode the push, the
// first batch, the rotating roll, the last Instance and the held roll; in
// full mode the draining roll and the canary step too.
func (m *repairRatioModel) moments() []scaleMoment {
	if m.full {
		return []scaleMoment{scaleAtIdle, scaleAtSettling, scaleAtRotating, scaleAtDraining, scaleAtLast, scaleAtHeld, scaleAtCanaryStep}
	}
	return []scaleMoment{scaleAtIdle, scaleAtSettling, scaleAtRotating, scaleAtLast, scaleAtHeld}
}

// repairLossCounts are the Instance counts one node held, the spread of
// the default scheduler at the small end and the packing of the gang
// scheduler at the large one.
var repairLossCounts = []int32{1, 3, 9, 16}

// lossesAt lists the losses tried at a moment, each resolved against the
// configuration so two losses that take the same Instances are tried
// once. Bounded mode takes the node deleted under old Instances of the
// prefill side at every count, of both sides at three and nine, and nine
// decode Instances, and the node stopped reporting under nine prefill
// Instances; at the push only nine of the prefill side and nine of both.
// Full mode takes every scope, count, kind and pick.
func (m *repairRatioModel) lossesAt(moment scaleMoment) []repairLoss {
	var candidates []repairLoss
	switch {
	case m.full:
		kinds := []lossKind{lossGone, lossUnreported}
		if m.w.cfg.shape.pods > 1 {
			kinds = append(kinds, lossMember)
		}
		for _, scope := range []lossScope{lossPrefill, lossDecode, lossBothSides} {
			for _, count := range repairLossCounts {
				for _, kind := range kinds {
					for _, pick := range []lossPick{pickOldFirst, pickNewFirst} {
						candidates = append(candidates, repairLoss{scope: scope, count: count, kind: kind, pick: pick})
					}
				}
			}
		}
	case moment == scaleAtIdle:
		candidates = []repairLoss{{scope: lossPrefill, count: 9}, {scope: lossBothSides, count: 9}}
	default:
		for _, count := range repairLossCounts {
			candidates = append(candidates, repairLoss{scope: lossPrefill, count: count})
			if count == 3 || count == 9 {
				candidates = append(candidates, repairLoss{scope: lossBothSides, count: count})
			}
		}
		candidates = append(candidates, repairLoss{scope: lossDecode, count: 9}, repairLoss{scope: lossPrefill, count: 9, kind: lossUnreported})
	}
	var out []repairLoss
	seen := map[string]bool{}
	for _, l := range candidates {
		parts := m.split(l)
		if len(parts) == 0 {
			continue
		}
		key := fmt.Sprintf("%v/%s/%s", parts, l.kind, l.pick)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, l)
	}
	return out
}

// split resolves a loss into the Instances it takes from each side: the
// whole count on one side, capped at the side's count; across both sides
// in the fleet's proportion, at least one on each. A loss of one Instance
// across both sides, or on a side the service does not have, is nothing.
func (m *repairRatioModel) split(l repairLoss) []lossPart {
	w := m.w
	prefill, decode := w.prefill(), w.decode()
	instances := l.count
	if l.kind != lossMember && w.cfg.shape.pods > 1 {
		// A node holds whole gangs only when the gangs are small enough to
		// sit on it together; the count names pods and the loss takes the
		// gangs they belong to.
		instances = (l.count + w.cfg.shape.pods - 1) / w.cfg.shape.pods
	}
	switch l.scope {
	case lossPrefill:
		return []lossPart{{side: 0, count: min(instances, prefill.h.replicas)}}
	case lossDecode:
		if decode == nil {
			return nil
		}
		return []lossPart{{side: 1, count: min(instances, decode.h.replicas)}}
	}
	if decode == nil || instances < 2 {
		return nil
	}
	total := float64(prefill.h.replicas + decode.h.replicas)
	onPrefill := int32(math.Round(float64(instances) * float64(prefill.h.replicas) / total))
	onPrefill = max(1, min(onPrefill, instances-1))
	return []lossPart{
		{side: 0, count: min(onPrefill, prefill.h.replicas)},
		{side: 1, count: min(instances-onPrefill, decode.h.replicas)},
	}
}

// pickIndices chooses the Instances of a side the node held, up to count:
// old first takes the Instances the roll has not reached, lowest first,
// then the ones with an attempt open, then the promoted ones; promoted
// first takes them in the other order, highest first.
func (m *repairRatioModel) pickIndices(s *scaleSide, count int32, pick lossPick) []int32 {
	w := m.w
	byIndex := w.livePodsByIndex(s)
	started := w.startedIndices(s)
	var old, starting, promoted []int32
	for _, r := range w.rows(s) {
		if len(byIndex[r.Index]) == 0 || replacementOrLeaving(r) {
			continue
		}
		switch {
		case r.RunningRevision == s.h.target.Name:
			promoted = append(promoted, r.Index)
		case started[r.Index]:
			starting = append(starting, r.Index)
		default:
			old = append(old, r.Index)
		}
	}
	groups := [][]int32{old, starting, promoted}
	if pick == pickNewFirst {
		groups = [][]int32{promoted, starting, old}
		for _, g := range groups {
			sort.Slice(g, func(i, j int) bool { return g[i] > g[j] })
		}
	}
	var order []int32
	for _, g := range groups {
		order = append(order, g...)
	}
	if int(count) < len(order) {
		order = order[:count]
	}
	return order
}

// tickUntilRebuildStarts ticks, at most limit times, until a lost Instance
// of side stands toward the target, and reports how many ticks that took
// and the lost Instances toward the target at that tick.
func (m *repairRatioModel) tickUntilRebuildStarts(s *scaleSide, limit int) (int, []int32) {
	for i := 1; i <= limit; i++ {
		m.w.tick()
		m.check()
		if toward := m.towardTheTarget(s); len(toward) > 0 {
			return i, toward
		}
	}
	return limit, nil
}

// apply lands one loss on the world: the Instances the node held on each
// side in scope are marked, what each side had moved toward the target is
// kept, and the pods leave the way the kind names.
func (m *repairRatioModel) apply(l repairLoss) {
	w := m.w
	w.path = append(w.path, l.String())
	m.reset()
	for _, s := range w.sides {
		if s.h.heldOn(s.h.target.Name) {
			m.heldBefore = true
		}
	}
	for _, part := range m.split(l) {
		s := w.sides[part.side]
		indices := m.pickIndices(s, part.count, l.pick)
		m.lost[s] = map[int32]bool{}
		for _, idx := range indices {
			w.markFaulted(s, idx)
			m.lost[s][idx] = true
		}
		m.startedAtLoss[s] = w.startedIndices(s)
		switch l.kind {
		case lossGone:
			m.removePods(s, indices, "")
		case lossMember:
			m.removePods(s, indices, "worker")
		case lossUnreported:
			m.stopNodeUnder(s, indices)
		}
	}
	m.lossTick, m.lossAt = w.ticks, w.clk.Now()
}

// removePods takes every live pod of the Instances out of the API at once,
// every pod of each when runner is empty and the named runner's pod
// otherwise, as the garbage collection behind a deleted Node does.
func (m *repairRatioModel) removePods(s *scaleSide, indices []int32, runner string) {
	w := m.w
	byIndex := w.livePodsByIndex(s)
	for _, idx := range indices {
		for _, pod := range byIndex[idx] {
			if runner != "" && pod.Labels[query.LabelRunner] != runner {
				continue
			}
			if err := s.h.c.Delete(s.h.ctx, pod, client.GracePeriodSeconds(0)); err != nil {
				w.t.Fatalf("remove pod %s: %v", pod.Name, err)
			}
		}
	}
}

// stopNodeUnder binds every live pod of the Instances to one new node, as
// a scheduler that packs them would have, and stops that node's kubelet. A
// pod the kubelet model has not reported yet is left as the API server
// and the scheduler leave a pod bound to a node whose kubelet never picks
// it up: created now, Pending, scheduled, with no container status.
func (m *repairRatioModel) stopNodeUnder(s *scaleSide, indices []int32) {
	w := m.w
	m.lossNodes++
	node := fmt.Sprintf("%s-lost-node-%d", s.comp, m.lossNodes)
	s.h.addNodes(node)
	byIndex := w.livePodsByIndex(s)
	for _, idx := range indices {
		for _, pod := range byIndex[idx] {
			pod.Spec.NodeName = node
			unreported := pod.CreationTimestamp.IsZero()
			if unreported {
				pod.CreationTimestamp = metav1.NewTime(w.clk.Now())
			}
			if err := s.h.c.Update(s.h.ctx, pod); err != nil {
				w.t.Fatalf("bind pod %s to %s: %v", pod.Name, node, err)
			}
			if !unreported {
				continue
			}
			pod.Status.Phase = corev1.PodPending
			setPodScheduled(pod, corev1.ConditionTrue, "", "", w.clk.Now())
			if err := s.h.c.Status().Update(s.h.ctx, pod); err != nil {
				w.t.Fatalf("write pod %s pending on %s: %v", pod.Name, node, err)
			}
		}
	}
	s.h.failNode(node)
}

// playOut ticks until the world has settled or the bound is reached, with
// this model's readings after every tick; it reports whether the world
// settled.
func (m *repairRatioModel) playOut() bool {
	w := m.w
	settling := w.startSettling()
	for i := 0; i < m.bound; i++ {
		key := w.tick()
		m.check()
		if settling.observe(w, key) {
			return true
		}
	}
	return false
}

// check runs this model's per-tick readings: the repair's progress, the
// version-mix lead and the surge ceiling.
func (m *repairRatioModel) check() {
	if len(m.lost) == 0 {
		return
	}
	m.readRepair()
	m.readLead()
	m.readCeiling()
}

// readRepair reads how far the repair of the lost Instances has come:
// every one with a replacement pod, every one serving again; and counts
// the ticks a lost Instance stands with no replacement pod while its side
// names a hold, by the hold's gate.
func (m *repairRatioModel) readRepair() {
	w := m.w
	built, serving := true, true
	for s, lost := range m.lost {
		byIndex := w.livePodsByIndex(s)
		rows := map[int32]workloadtypes.InstanceStatus{}
		for _, r := range w.rows(s) {
			rows[r.Index] = r
		}
		unbuilt := false
		for idx := range lost {
			if len(byIndex[idx]) == 0 {
				built, unbuilt = false, true
			}
			r, ok := rows[idx]
			if !ok || r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil || !w.servingSet(s, byIndex[idx]) {
				serving = false
			}
		}
		if unbuilt && s.h.hold != nil {
			m.waits[string(s.h.hold.Gate)]++
		}
	}
	if built && m.builtTick < 0 {
		m.builtTick = w.ticks - m.lossTick
	}
	if serving && m.restoredTick < 0 {
		m.restoredTick = w.ticks - m.lossTick
		loss := w.path[len(w.path)-1]
		for i := len(w.path) - 1; i >= 0; i-- {
			if strings.HasPrefix(w.path[i], "node ") || strings.HasPrefix(w.path[i], "a worker") {
				loss = w.path[i]
				break
			}
		}
		if prior, ok := m.restores[loss]; !ok || m.restoredTick > prior.restoredTicks {
			m.restores[loss] = repairRestore{loss: loss, builtTicks: m.builtTick, restoredTicks: m.restoredTick, restoredAfter: w.clk.Now().Sub(m.lossAt)}
		}
	}
}

// repairTolerance is the tolerance a ratio rule holds the pair to now, and
// whether one governs: the group's rule at the wide tolerance, else
// keepRatio at the chart's default, else none.
func (m *repairRatioModel) repairTolerance() (float64, bool) {
	w := m.w
	if w.canaryStep >= 0 || w.cfg.settings.sequential || w.decode() == nil {
		return 0, false
	}
	switch {
	case w.recordedRatioRule():
		return float64(scaleRollTolerance) / 100, true
	case w.cfg.settings.keepRatio:
		return float64(scaleRollKeepRatioTolerance) / 100, true
	}
	return 0, false
}

// shares reads one side's moved and movable Instances the way the scale
// model's version-mix reading does, the Instances in exclude read as not
// moved.
func (m *repairRatioModel) shares(s *scaleSide, exclude map[int32]bool) (moved, movable int32) {
	w := m.w
	held := w.heldIndices(s)
	started := w.startedIndices(s)
	for _, r := range w.rows(s) {
		if held[r.Index] || replacementOrLeaving(r) {
			continue
		}
		movable++
		if started[r.Index] && !exclude[r.Index] {
			moved++
		}
	}
	if w.endedBatchUnseen(s) {
		moved = min(moved+w.stepOf(movable), movable)
	}
	return moved, movable
}

// rebuiltBeyondThePlan is, per side, the lost Instances that stand toward
// the target now and did not when the loss landed: the rebuilds on the new
// version the gates were not asked about.
func (m *repairRatioModel) rebuiltBeyondThePlan(s *scaleSide) map[int32]bool {
	out := map[int32]bool{}
	started := m.w.startedIndices(s)
	for idx := range m.lost[s] {
		if started[idx] && !m.startedAtLoss[s][idx] {
			out[idx] = true
		}
	}
	return out
}

// lead reads the two sides' new-version shares, the gap between them and
// the gap the rule allows (the tolerance plus one step of the leading
// side), with the rebuilds beyond the plan left in or read out.
func (m *repairRatioModel) lead(tolerance float64, withoutRebuilds bool) (repairLead, bool) {
	w := m.w
	prefill, decode := w.prefill(), w.decode()
	exclude := map[*scaleSide]map[int32]bool{}
	var rebuilt int32
	for _, s := range []*scaleSide{prefill, decode} {
		if withoutRebuilds {
			exclude[s] = m.rebuiltBeyondThePlan(s)
		}
		rebuilt += int32(len(m.rebuiltBeyondThePlan(s)))
	}
	out := repairLead{rebuilt: rebuilt}
	out.prefillMoved, out.prefillMovable = m.shares(prefill, exclude[prefill])
	out.decodeMoved, out.decodeMovable = m.shares(decode, exclude[decode])
	if out.prefillMovable <= 0 || out.decodeMovable <= 0 {
		return out, false
	}
	prefillShare := float64(out.prefillMoved) / float64(out.prefillMovable)
	decodeShare := float64(out.decodeMoved) / float64(out.decodeMovable)
	out.gap = prefillShare - decodeShare
	out.step = w.stepOf(out.prefillMovable)
	out.allowed = tolerance + float64(out.step)/float64(out.prefillMovable)
	if out.gap < 0 {
		out.gap = -out.gap
		out.step = w.stepOf(out.decodeMovable)
		out.allowed = tolerance + float64(out.step)/float64(out.decodeMovable)
	}
	return out, true
}

// readLead holds the two sides' new-version shares within the ratio rule's
// tolerance plus one step. While a lost Instance rebuilt on the new version
// stands in the shares, the excess is the rebuilds' own, whether they
// opened it themselves or the gates admitted the other side's starts on
// the strength of the share they added; the message carries the lead
// without them. A gap in a play with no such rebuild is the gates' own and
// carries the scale model's class for it.
func (m *repairRatioModel) readLead() {
	w := m.w
	tolerance, governed := m.repairTolerance()
	if !governed {
		return
	}
	actual, ok := m.lead(tolerance, false)
	if !ok || actual.gap <= actual.allowed+1e-9 {
		return
	}
	without, _ := m.lead(tolerance, true)
	class := "version-mix"
	switch {
	case actual.rebuilt > 0:
		class = knownRebuildsOutrunTheRatio
	case !w.cfg.settings.keepRatio:
		class = "version-mix-by-batch-number"
	}
	if class == knownRebuildsOutrunTheRatio && actual.gap > m.worstLead.gap {
		m.worstLead, m.worstLeadPath = actual, strings.Join(w.path, " -> ")
	}
	w.note(class, "%d lost Instances were rebuilt on the new version with no gate asked: the new version reads %d of %d prefill (%.0f points) beside %d of %d decode (%.0f points), a lead of %.0f points against %.0f allowed (the tolerance of %.0f plus one step of %d); without the rebuilds the lead is %.0f points",
		actual.rebuilt, actual.prefillMoved, actual.prefillMovable, 100*float64(actual.prefillMoved)/float64(actual.prefillMovable),
		actual.decodeMoved, actual.decodeMovable, 100*float64(actual.decodeMoved)/float64(actual.decodeMovable),
		100*actual.gap, 100*actual.allowed, 100*tolerance, actual.step, 100*without.gap)
}

// readCeiling holds every side to the pods its surge budget allows above
// its count, as an operator reads a surge budget: a side that drains
// first builds nothing above its count, a side that surges at most its
// surge budget's Instances. The Instances a scale-down is removing are
// not pods above the count: the engine finishes their drain.
func (m *repairRatioModel) readCeiling() {
	w := m.w
	for _, s := range w.sides {
		if s.comp == workloadtypes.ComponentRouter {
			continue
		}
		per := w.podsPerInstance(s)
		if per <= 0 {
			continue
		}
		leaving := map[int32]bool{}
		for _, r := range w.rows(s) {
			if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationDelete {
				leaving[r.Index] = true
			}
		}
		var live int32
		for idx, pods := range w.livePodsByIndex(s) {
			if !leaving[idx] {
				live += int32(len(pods))
			}
		}
		built := (live + per - 1) / per
		allowed := int32(0)
		if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			budget := escalation.PerComponentMaxSurgeBudget(s.h.lifecycle.UpdateStrategy.RollingUpdate, s.h.replicas)
			if budget == escalation.BudgetNoLimit {
				continue
			}
			allowed = budget
		}
		if built > s.h.replicas+allowed {
			w.note("pods-above-the-surge-ceiling", "%s has pods for %d Instances against %d wanted and a surge budget of %d: %s", s.comp, built, s.h.replicas, allowed, w.picture())
		}
	}
}

// classify reads the end of a play: the roll complete; held where it stood
// held before the loss; or the scale model's reading of an unfinished roll
// at rest, with a roll the loss itself left held named as such.
func (m *repairRatioModel) classify(settled bool) {
	w := m.w
	if !settled {
		w.note("did-not-settle", "the world kept changing to the end of the bound: %s", w.picture())
		return
	}
	if w.complete() {
		w.note("complete", "the roll ended after the loss")
		return
	}
	for _, s := range w.sides {
		if s.h.heldOn(s.h.target.Name) && !m.heldBefore {
			w.note("held-by-the-loss", "the loss left a retry schedule spent: %s", w.picture())
			return
		}
	}
	if m.attemptWaitsOnANeverStartedPodOfALostNode() {
		w.note(knownNeverStartedPodOfALostNode, "an attempt waits on a pod that never started on a node that stopped reporting, and names no hold: %s", w.picture())
		return
	}
	w.classifyEnd(true)
}

// neverStartedOnALostNode reports a pod bound to a node whose kubelet
// stopped before it ever ran a container: Pending, not on its way out,
// with no container status, on a node the harness stopped.
func neverStartedOnALostNode(s *scaleSide, pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || len(pod.Status.ContainerStatuses) > 0 {
		return false
	}
	if pod.Status.Phase != corev1.PodPending && pod.Status.Phase != "" {
		return false
	}
	return s.h.deadNodes[pod.Spec.NodeName]
}

// attemptWaitsOnANeverStartedPodOfALostNode reads the picture of a roll
// at rest whose every unfinished side either has an open attempt (an
// update or a create) waiting on a pod that never started on a node that
// stopped reporting, or holds on a peer gate or a budget for such a side.
func (m *repairRatioModel) attemptWaitsOnANeverStartedPodOfALostNode() bool {
	w := m.w
	waiting, peers := 0, 0
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		found := false
		for _, pod := range w.pods(s) {
			idx, ok := query.InstanceIdxFromLabels(pod)
			if !ok || !neverStartedOnALostNode(s, pod) {
				continue
			}
			for _, r := range w.rows(s) {
				if r.Index == idx && r.Operation != nil && (r.Operation.Type == workloadtypes.InstanceOperationUpdate || r.Operation.Type == workloadtypes.InstanceOperationCreate) {
					found = true
				}
			}
		}
		switch {
		case found:
			waiting++
		case s.h.hold != nil && (s.h.hold.Gate == workloadtypes.RolloutHoldGateRatio || s.h.hold.Gate == workloadtypes.RolloutHoldGatePairing || s.h.hold.Gate == workloadtypes.RolloutHoldGateSequential || s.h.hold.Gate == workloadtypes.RolloutHoldGateBudget):
			peers++
		default:
			return false
		}
	}
	return waiting > 0
}

// explore runs one configuration: the plain roll with its moments kept,
// every loss at every moment played to its end, then the random runs.
func (m *repairRatioModel) explore(seed int64) {
	w := m.w
	w.reachIdle()
	snaps := w.captureMoments(m.bound)
	for _, moment := range m.moments() {
		snap := snaps[moment]
		if snap == nil {
			continue
		}
		for _, l := range m.lossesAt(moment) {
			if w.ticks >= m.budget {
				m.skipped++
				continue
			}
			w.restore(snap)
			w.path = append(w.path, "at "+moment.String())
			if moment == scaleAtIdle {
				w.push(fixedImage)
			}
			m.apply(l)
			m.probes++
			m.classify(m.playOut())
		}
	}
	m.randomRuns(snaps[scaleAtIdle], seed)
}

// randomRuns plays the roll from idle with one or two losses and, in half
// of the runs, one of the operator's rotating-moment moves, each at a
// random tick, under a fixed seed.
func (m *repairRatioModel) randomRuns(idle *scaleSnapshot, seed int64) {
	w := m.w
	if w.decode() == nil {
		return
	}
	runs := 2
	if m.full {
		runs = 10
	}
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		if w.ticks >= m.budget {
			m.skipped++
			continue
		}
		w.restore(idle)
		m.reset()
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		w.push(fixedImage)
		losses := m.lossesAt(scaleAtRotating)
		lossesLeft := 1 + rng.Intn(2)
		operatorMoves := rng.Intn(2)
		m.probes++
		m.runs++
		settling := w.startSettling()
		settled := false
		for i := 0; i < m.bound && !settled; i++ {
			switch {
			case lossesLeft > 0 && rng.Intn(5) == 0:
				m.apply(losses[rng.Intn(len(losses))])
				lossesLeft--
				settling = w.startSettling()
			case operatorMoves > 0 && rng.Intn(6) == 0:
				moves := w.boundedMoves(scaleAtRotating)
				w.apply(moves[rng.Intn(len(moves))])
				operatorMoves--
				settling = w.startSettling()
			}
			key := w.tick()
			m.check()
			settled = settling.observe(w, key)
		}
		m.classify(settled)
	}
}

// repairRatioReferenceConfigs are the configurations every run explores:
// the reference shapes under their reference settings, the ratio
// rule on most of them, both strategies and their mix, gangs of two and
// four, a partition, a canary, a scaling policy and a router.
func repairRatioReferenceConfigs() []scaleConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []scaleConfig{
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: surge, maintainRatio: true}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}},
		{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: recreate, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent}},
		{shape: scaleShape{15, 15, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true, firstSide: v1beta1.EngineComponent}},
		{shape: scaleShape{24, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true, partition: 2}},
		{shape: scaleShape{30, 10, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true, policy: true}},
		{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true}},
		{shape: scaleShape{12, 4, 4}, settings: scaleSettings{prefill: surge, decode: surge, policy: true}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true, router: true}},
	}
}

// repairRatioConfigs lists the configurations of a run: the reference
// ones, and in full mode every configuration of the scale model beside
// them.
func repairRatioConfigs(full bool) []scaleConfig {
	configs := repairRatioReferenceConfigs()
	if !full {
		return configs
	}
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	for _, cfg := range scaleConfigs(true) {
		if !seen[cfg.String()] {
			seen[cfg.String()] = true
			configs = append(configs, cfg)
		}
	}
	return configs
}

// The classes this model names: the known picture is reported, not
// failed, until a change of behaviour removes the entry and the lock test that holds it;
// an attempt waiting on a pod that never started on a lost node is a
// finding, held closed by TestUpdate_ANewPodThatNeverRanOnANodeThatStoppedReportingIsBuiltAgainElsewhere.
const (
	knownRebuildsOutrunTheRatio     = "known-rebuilds-on-the-new-version-outrun-the-ratio"
	knownNeverStartedPodOfALostNode = "attempt-waits-on-a-never-started-pod-of-a-lost-node"
)

// knownRepairRatioClasses are the finding classes this model shows on the
// current engine, each with the picture behind it.
var knownRepairRatioClasses = map[string]string{
	knownRebuildsOutrunTheRatio: "Instances that lose every pod under an open roll are handed to the roll, written Pending and rebuilt by the Create pass on the new version in one pass with no coordination gate and no budget asked, under both strategies; an Instance whose pods are listed but serve nothing is recreated by the update pass exempt from the gate; so a loss of many Instances on one side puts that side's new-version share past the ratio rule's tolerance plus one step at once, where the gates admit one step at a time (held by TestRepairsUnderTheRatioGate_NineLostPrefillInstancesAreRebuiltOnTheNewVersionAtOnce and TestRepairsUnderTheRatioGate_UnderRecreatePodTheLostInstancesAreRebuiltOnTheNewVersionAtOnceToo)",
}

// repairRatioExpected reports an end the engine owes, counted and not
// failed: the roll complete, or held where it stood held before the loss.
func repairRatioExpected(class string) bool {
	return class == "complete" || class == "held"
}

// repairRatioResult is what one configuration's exploration found.
type repairRatioResult struct {
	cfg                                                     scaleConfig
	states, ticks, passes, gateCalls, probes, skipped, runs int
	counts                                                  map[string]int
	findings                                                map[string]scaleFinding
	restores                                                map[string]repairRestore
	waits                                                   map[string]int
	worstLead                                               repairLead
	worstLeadPath                                           string
	took                                                    time.Duration
}

// repairRatioExplore runs the model over every configuration, one subtest
// per configuration in parallel, and reports every class, failing on the
// classes that are neither owed ends nor known.
func repairRatioExplore(t *testing.T) {
	t.Helper()
	full := os.Getenv(repairRatioFullEnv) == "full"
	only := os.Getenv(repairRatioOnlyEnv)
	start := time.Now()
	var configs []scaleConfig
	for _, cfg := range repairRatioConfigs(full) {
		if only == "" || strings.Contains(cfg.String(), only) {
			configs = append(configs, cfg)
		}
	}
	results := make([]repairRatioResult, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				w := newScaleWorld(t, cfg)
				m := newRepairRatioModel(w, full)
				m.explore(int64(i + 1))
				results[i] = repairRatioResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, gateCalls: w.gateCalls,
					probes: m.probes, skipped: m.skipped, runs: m.runs, counts: w.counts, findings: w.findings,
					restores: m.restores, waits: m.waits, worstLead: m.worstLead, worstLeadPath: m.worstLeadPath, took: time.Since(began)}
			})
		}
	})
	repairRatioReport(t, configs, results, time.Since(start))
}

// longestRestore is the slowest repair among a configuration's losses.
func longestRestore(restores map[string]repairRestore) (repairRestore, bool) {
	var out repairRestore
	found := false
	for _, r := range restores {
		if !found || r.restoredTicks > out.restoredTicks {
			out, found = r, true
		}
	}
	return out, found
}

// repairRatioReport prints every configuration's counts, its slowest repair
// and widest lead, every class with its examples, and fails the classes the
// engine does not owe.
func repairRatioReport(t *testing.T, configs []scaleConfig, results []repairRatioResult, took time.Duration) {
	t.Helper()
	totals, configurations := map[string]int{}, map[string]int{}
	examples := map[string][]scaleExample{}
	waits := map[string]int{}
	var states, ticks, passes, gateCalls, probes, skipped, runs int
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		passes += res.passes
		gateCalls += res.gateCalls
		probes += res.probes
		skipped += res.skipped
		runs += res.runs
		var parts []string
		for class, c := range res.counts {
			totals[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		for gate, c := range res.waits {
			waits[gate] += c
		}
		line := fmt.Sprintf("config %d/%d [%s]: %d states, %d ticks, %d losses (%d skipped past the tick budget), %d random runs, %s: %s",
			n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.runs, res.took.Round(time.Second), strings.Join(parts, " "))
		if r, ok := longestRestore(res.restores); ok {
			line += fmt.Sprintf("\n    slowest repair: every lost Instance had a pod %d tick(s) after the loss and served again %d tick(s) (%s) after it, under %q", r.builtTicks, r.restoredTicks, r.restoredAfter.Round(time.Second), r.loss)
		}
		if res.worstLead.rebuilt > 0 {
			l := res.worstLead
			line += fmt.Sprintf("\n    widest lead the rebuilds opened: %.0f points against %.0f allowed (%d of %d prefill beside %d of %d decode, %d rebuilt) on %s", 100*l.gap, 100*l.allowed, l.prefillMoved, l.prefillMovable, l.decodeMoved, l.decodeMovable, l.rebuilt, res.worstLeadPath)
		}
		t.Log(line)
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 6 {
				examples[class] = append(examples[class], scaleExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	var waitParts []string
	for gate, c := range waits {
		waitParts = append(waitParts, fmt.Sprintf("%s=%d", gate, c))
	}
	sort.Strings(waitParts)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d gate questions, %d losses (%d skipped past the tick budget), %d random runs, %s; ticks a lost Instance stood unbuilt while its side held, by gate: %s",
		len(configs), states, ticks, passes, gateCalls, probes, skipped, runs, took.Round(time.Second), strings.Join(waitParts, " "))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals[class], configurations[class])
		if repairRatioExpected(class) {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		if known := knownRepairRatioClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		if known := knownScaleFindingClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
	}
}

// TestRepairsUnderTheRatioGate_EveryLossLeavesTheRollAWayOut explores every
// configuration: a node lost under 1, 3, 9 or 16 Instances of one side or
// of both, at every moment of a roll, leaves a roll that finishes, or
// holds where it stood held before, within its budgets, with every lost
// Instance rebuilt and serving, and with the version mix inside the ratio
// rule except where the known class names the rebuilds.
func TestRepairsUnderTheRatioGate_EveryLossLeavesTheRollAWayOut(t *testing.T) {
	repairRatioExplore(t)
}

// repairWorldAtSettling builds a configuration's world, pushes version 2
// and plays the roll to its first batch, before any Instance serves the
// new version.
func repairWorldAtSettling(t *testing.T, cfg scaleConfig) (*scaleWorld, *repairRatioModel) {
	t.Helper()
	w := newScaleWorld(t, cfg)
	m := newRepairRatioModel(w, false)
	w.reachIdle()
	w.push(fixedImage)
	for i := 0; i < 40 && !w.momentReached(scaleAtSettling); i++ {
		w.tick()
	}
	if !w.momentReached(scaleAtSettling) {
		t.Fatalf("the first batch did not open: %s", w.picture())
	}
	return w, m
}

// towardTheTarget lists, of a side's lost Instances, the ones whose row
// stands toward the target: promoted on it, or with an attempt toward it.
func (m *repairRatioModel) towardTheTarget(s *scaleSide) []int32 {
	started := m.w.startedIndices(s)
	var out []int32
	for idx := range m.lost[s] {
		if started[idx] {
			out = append(out, idx)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// TestRepairsUnderTheRatioGate_NineLostPrefillInstancesAreRebuiltOnTheNewVersionAtOnce
// holds the picture the model found on a 16:8 service under the gang
// scheduler. 16 prefill and 8 decode
// under SurgeThenDrain at ten percent with maintainRatio at a tolerance
// of 20; the first batch is open, nothing serves version 2 yet. A node
// deleted from the API with its kubelet stopped takes the pods of nine
// prefill Instances on version 1. The next pass rebuilds all nine on
// version 2 with no gate asked, so the new version reads nine or more of
// 16 prefill beside at most one of 8 decode, a lead past the tolerance
// plus one step; the prefill side then holds on the ratio gate while the
// decoder catches up, and the roll finishes. When the engine rebuilds the
// lost Instances on the version they ran, or paces their rebuild on the
// new version through the gate, this test fails and the known class goes
// with it.
func TestRepairsUnderTheRatioGate_NineLostPrefillInstancesAreRebuiltOnTheNewVersionAtOnce(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}
	w, m := repairWorldAtSettling(t, cfg)
	m.apply(repairLoss{scope: lossPrefill, count: 9})
	prefill := w.prefill()
	if len(m.lost[prefill]) != 9 {
		t.Fatalf("the loss took %d prefill Instances, not nine: %s", len(m.lost[prefill]), w.picture())
	}
	ticks, toward := m.tickUntilRebuildStarts(prefill, 4)
	lead, ok := m.lead(float64(scaleRollTolerance)/100, false)
	t.Logf("%d pass(es) after the loss: %d of the nine lost Instances stand toward version 2 (%v); the new version reads %d of %d prefill beside %d of %d decode, a lead of %.0f points against %.0f allowed: %s",
		ticks, len(toward), toward, lead.prefillMoved, lead.prefillMovable, lead.decodeMoved, lead.decodeMovable, 100*lead.gap, 100*lead.allowed, w.picture())
	if len(toward) != 9 {
		t.Fatalf("the picture moved: %d of the nine lost Instances were rebuilt on version 2 in one pass, not nine; if the engine now rebuilds them on version 1 or paces them through the gate, remove the known class and this lock: %s", len(toward), w.picture())
	}
	if !ok || lead.gap <= lead.allowed+1e-9 {
		t.Fatalf("the picture moved: the lead after the rebuilds is %.0f points against %.0f allowed; remove the known class and this lock: %s", 100*lead.gap, 100*lead.allowed, w.picture())
	}
	ratioHolds := 0
	settling := w.startSettling()
	settled := false
	for i := 0; i < m.bound && !settled; i++ {
		key := w.tick()
		m.check()
		if hold := prefill.h.hold; hold != nil && hold.Gate == workloadtypes.RolloutHoldGateRatio {
			ratioHolds++
		}
		settled = settling.observe(w, key)
	}
	if !settled || !w.complete() {
		t.Fatalf("the roll must finish after the loss: %s", w.picture())
	}
	if ratioHolds == 0 {
		t.Fatalf("the picture moved: the prefill side never held on the ratio gate while the decoder caught up; remove the known class and this lock: %s", w.picture())
	}
	if _, class := w.findings[knownRebuildsOutrunTheRatio]; !class {
		t.Fatalf("the picture moved: the model's reading did not name the rebuilds; remove the known class and this lock: %v", w.counts)
	}
	t.Logf("the prefill side held on the ratio gate for %d tick(s) while the decoder caught up, and the roll finished: %s", ratioHolds, w.picture())
}

// TestRepairsUnderTheRatioGate_UnderRecreatePodTheLostInstancesAreRebuiltOnTheNewVersionAtOnceToo
// holds the drain-first face of the same picture. 16 prefill and 8 decode
// under RecreatePod at ten percent with maintainRatio at a tolerance of
// 20; the first batch is open. A node deleted from the API takes the pods
// of nine prefill Instances on version 1. The pass after the loss writes
// the nine rows Pending and the next builds all nine on version 2 through
// the Create pass, with no coordination gate and no unavailability budget
// asked, so the new version's prefill share passes the tolerance plus one
// step at once. When the engine rebuilds the lost Instances on the
// version they ran, or paces their rebuild through the gate or the
// budget, this test fails and the known class goes with it.
func TestRepairsUnderTheRatioGate_UnderRecreatePodTheLostInstancesAreRebuiltOnTheNewVersionAtOnceToo(t *testing.T) {
	recreate := workloadtypes.UpdateStrategyRecreatePod
	cfg := scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}}
	w, m := repairWorldAtSettling(t, cfg)
	m.apply(repairLoss{scope: lossPrefill, count: 9})
	prefill := w.prefill()
	if len(m.lost[prefill]) != 9 {
		t.Fatalf("the loss took %d prefill Instances, not nine: %s", len(m.lost[prefill]), w.picture())
	}
	ticks, first := m.tickUntilRebuildStarts(prefill, 4)
	lead, ok := m.lead(float64(scaleRollTolerance)/100, false)
	t.Logf("%d pass(es) after the loss: %d of the nine lost Instances stand toward version 2 (%v); the new version reads %d of %d prefill beside %d of %d decode, a lead of %.0f points against %.0f allowed: %s",
		ticks, len(first), first, lead.prefillMoved, lead.prefillMovable, lead.decodeMoved, lead.decodeMovable, 100*lead.gap, 100*lead.allowed, w.picture())
	if len(first) != 9 {
		t.Fatalf("the picture moved: %d of the nine lost Instances were rebuilt on version 2 in the first pass that rebuilt one, not nine; if the engine now rebuilds them on version 1 or paces them through the gate or the budget, remove the known class and this lock: %s", len(first), w.picture())
	}
	if !ok || lead.gap <= lead.allowed+1e-9 {
		t.Fatalf("the picture moved: the lead after the rebuilds is %.0f points against %.0f allowed; remove the known class and this lock: %s", 100*lead.gap, 100*lead.allowed, w.picture())
	}
	settling := w.startSettling()
	settled := false
	for i := 0; i < m.bound && !settled; i++ {
		key := w.tick()
		m.check()
		settled = settling.observe(w, key)
	}
	if !settled || !w.complete() {
		t.Fatalf("the roll must finish after the loss: %s", w.picture())
	}
	if _, class := w.findings[knownRebuildsOutrunTheRatio]; !class {
		t.Fatalf("the picture moved: the lead never passed the tolerance through the rebuilds; remove the known class and this lock: %v", w.counts)
	}
	r, ok := longestRestore(m.restores)
	if !ok {
		t.Fatalf("the lost Instances never served again: %s", w.picture())
	}
	t.Logf("every lost Instance had a pod %d tick(s) after the loss and served again %d tick(s) (%s) after it; the widest lead the rebuilds opened was %.0f points against %.0f allowed; the roll finished: %s",
		r.builtTicks, r.restoredTicks, r.restoredAfter.Round(time.Second), 100*m.worstLead.gap, 100*m.worstLead.allowed, w.picture())
}

// TestRepairsUnderTheRatioGate_ALossInTheFleetsProportionKeepsTheVersionMix
// reads the other face of the rule: 16 prefill and 8 decode under
// SurgeThenDrain at ten percent with maintainRatio at a tolerance of 20;
// the first batch is open. A node deleted from the API takes the pods of
// six prefill and three decode Instances on version 1, the fleet's own
// proportion. Both sides' lost Instances are rebuilt on version 2 with no
// gate asked, and the two sides' new-version shares stay within the
// tolerance plus one step throughout: the count lost is not what moves
// the mix, the side it is lost from is.
func TestRepairsUnderTheRatioGate_ALossInTheFleetsProportionKeepsTheVersionMix(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}
	w, m := repairWorldAtSettling(t, cfg)
	m.apply(repairLoss{scope: lossBothSides, count: 9})
	if got, want := len(m.lost[w.prefill()]), 6; got != want {
		t.Fatalf("the loss took %d prefill Instances, not %d", got, want)
	}
	if got, want := len(m.lost[w.decode()]), 3; got != want {
		t.Fatalf("the loss took %d decode Instances, not %d", got, want)
	}
	if !m.playOut() || !w.complete() {
		t.Fatalf("the roll must finish after the loss: %s", w.picture())
	}
	if c := w.counts[knownRebuildsOutrunTheRatio]; c != 0 {
		t.Fatalf("a loss in the fleet's proportion moved the version mix past the tolerance on %d tick(s): %s", c, w.findings[knownRebuildsOutrunTheRatio].message)
	}
	r, _ := longestRestore(m.restores)
	t.Logf("nine Instances lost in the fleet's proportion were rebuilt on version 2 (every one with a pod %d tick(s) after the loss, serving %d tick(s) after it) and the version mix stayed within the tolerance: %s", r.builtTicks, r.restoredTicks, w.picture())
}

// repairWorldAtLast builds a configuration's world, pushes version 2 and
// plays the roll to its last Instances: every other Instance promoted, the
// last attempts open.
func repairWorldAtLast(t *testing.T, cfg scaleConfig) (*scaleWorld, *repairRatioModel) {
	t.Helper()
	w := newScaleWorld(t, cfg)
	m := newRepairRatioModel(w, false)
	w.reachIdle()
	w.push(fixedImage)
	for i := 0; i < 80 && !w.momentReached(scaleAtLast); i++ {
		w.tick()
	}
	if !w.momentReached(scaleAtLast) {
		t.Fatalf("the last Instance did not open: %s", w.picture())
	}
	return w, m
}

// TestRepairsUnderTheRatioGate_ANodeThatStopsReportingUnderTheLastSurgeIsRebuiltElsewhere
// holds the rule. 16 prefill and 8 decode under SurgeThenDrain
// at ten percent with maintainRatio; the roll is at its last two prefill
// Instances, their replacements just created. The node that holds those
// two Instances' old pods and replacements, and seven promoted Instances'
// pods, stops reporting. After the force-delete threshold the engine
// removes every pod the node held, the two replacements that never ran a
// container included, builds them again on live nodes, and the roll
// finishes with nothing left on the lost node.
func TestRepairsUnderTheRatioGate_ANodeThatStopsReportingUnderTheLastSurgeIsRebuiltElsewhere(t *testing.T) {
	surge := workloadtypes.UpdateStrategySurgeThenDrain
	cfg := scaleConfig{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, maintainRatio: true}}
	w, m := repairWorldAtLast(t, cfg)
	m.apply(repairLoss{scope: lossPrefill, count: 9, kind: lossUnreported})
	settled := m.playOut()
	prefill := w.prefill()
	var left []string
	for _, pod := range w.pods(prefill) {
		if prefill.h.deadNodes[pod.Spec.NodeName] {
			left = append(left, pod.Name)
		}
	}
	t.Logf("settled=%t after the loss: %s; pods left on the lost node: %v", settled, w.picture(), left)
	if !settled || !w.complete() {
		t.Fatalf("the roll must finish after the node stopped reporting under its last replacements: %s", w.picture())
	}
	if len(left) != 0 {
		t.Fatalf("pods left on the lost node after the roll finished: %v", left)
	}
	if c := w.counts[knownNeverStartedPodOfALostNode]; c != 0 {
		t.Fatalf("an attempt waited on a never-run pod of the lost node on %d tick(s): %s", c, w.findings[knownNeverStartedPodOfALostNode].message)
	}
}

// Tracking deadlines while an old gang leaves service.

// This file drives the production engine through the second half of a
// SurgeThenDrain roll, the part after the replacement serves: the
// readiness window the replacement holds Ready for, the old pods leaving
// rotation, and their termination. A surge pair opens with one deadline
// on both rows (the attempt's InstanceReadyTimeout), the step advances
// Surge -> SurgeDrain without touching it, and the escalation leaves a
// pair whose pod set serves alone. The question is what the rows say when
// that deadline passes during a wait the engine has decided to sit out.
//
// The world is the recovery harness: one Component, gangs of one to eight
// pods, one to four Instances, SurgeThenDrain at a surge of one, the
// endpoint model on, the kubelet termination model holding a deleted pod
// for its grace. The old pods leave together, one at a time, or with one
// member whose kubelet stops reporting for a while or for good. Both
// schedulers' timing are configurations: every member placed together,
// or the workers placed one tick after the leader. The deadline is placed
// by a reference run of the same shape: inside the readiness window,
// inside the old pods' termination, or past everything.
//
// The probe at every pass: a row whose operation deadline has passed
// carries a waiting token, the Component carries a rollout hold, or the
// row has changed since the previous pass (the engine acted within one
// pass). A row that stands still past its deadline with neither is a
// finding; one that stands so for longer than the grace and a few passes
// is a finding of its own. The budgets hold at every pass (never more
// than one gang beside the fleet, no old gang deleted before its
// replacement serves), and every roll finishes on the target unless a
// kubelet never returns. OME_SURGE_DRAIN_HUNT=full widens the
// configurations and adds seeded random deadlines;
// OME_SURGE_DRAIN_HUNT_ONLY=<text> keeps the configurations whose name
// carries the text.

const (
	surgeDrainFullEnv = "OME_SURGE_DRAIN_HUNT"
	surgeDrainOnlyEnv = "OME_SURGE_DRAIN_HUNT_ONLY"
	// surgeDrainStep is the clock step of a pass: one operation requeue.
	surgeDrainStep = 5 * time.Second
	// surgeDrainTickBudget bounds the passes one run may take.
	surgeDrainTickBudget = 600
	// surgeDrainUnreportedPasses is how many passes a member's kubelet stops
	// reporting under the one-unreported pattern before it reports again.
	surgeDrainUnreportedPasses = 12
	// surgeDrainLongTimeout places the deadline past every wait.
	surgeDrainLongTimeout = 4 * time.Hour
)

// surgeLeaving is how the old pods leave once the engine deletes them.
type surgeLeaving string

const (
	// leaveTogether: every old pod finishes terminating at its grace.
	leaveTogether surgeLeaving = "together"
	// leaveOneByOne: the old pods finish one pass apart, in name order.
	leaveOneByOne surgeLeaving = "one-by-one"
	// leaveOneUnreported: one old pod's kubelet stops reporting at the
	// delete and reports again surgeDrainUnreportedPasses passes later.
	leaveOneUnreported surgeLeaving = "one-unreported"
	// leaveOneLost: one old pod's kubelet never reports again.
	leaveOneLost surgeLeaving = "one-lost"
)

// surgeMoment names where the pair's deadline falls.
type surgeMoment string

const (
	// momentInWindow: while the replacement holds Ready for the window.
	momentInWindow surgeMoment = "window"
	// momentInTermination: while the old pods terminate.
	momentInTermination surgeMoment = "termination"
	// momentNever: past every wait, so the deadline never passes.
	momentNever surgeMoment = "never"
	// momentRandom: a seeded offset between the pair's open and its end.
	momentRandom surgeMoment = "random"
)

// surgeDrainConfig is one configuration of the model.
type surgeDrainConfig struct {
	pods      int32
	instances int32
	grace     time.Duration
	leaving   surgeLeaving
	staggered bool
	window    int32
	moment    surgeMoment
	// seed drives the random moment's offset.
	seed int64
}

func (c surgeDrainConfig) String() string {
	timing := "gang-timing"
	if c.staggered {
		timing = "staggered-timing"
	}
	return fmt.Sprintf("%dx%d/grace%ds/%s/%s/window%d/%s", c.instances, c.pods, int(c.grace.Seconds()), c.leaving, timing, c.window, c.moment)
}

// surgeDrainShapes are the shapes of the bounded mode: the reference shape
// (three gangs of two), a single gang of four, two gangs of eight and two
// single-pod Instances.
var surgeDrainShapes = [][2]int32{{3, 2}, {1, 4}, {2, 8}, {2, 1}}

// surgeDrainConfigs lists the configurations. Bounded: the reference shape
// under both timings, every leaving pattern and both placed moments, plus
// a seeded sample of the other shapes. Full: the grid over gangs of one
// to eight pods, one to four Instances, four graces, every pattern, both
// timings and both windows, with a random moment per shape. Every
// configuration runs the batched status path, the one the manager wires.
func surgeDrainConfigs(full bool) []surgeDrainConfig {
	if full {
		return surgeDrainFullConfigs()
	}
	return surgeDrainBoundedConfigs()
}

// surgeDrainAdd appends c unless it places the deadline inside a window
// the configuration does not have.
func surgeDrainAdd(out []surgeDrainConfig, c surgeDrainConfig) []surgeDrainConfig {
	if c.moment == momentInWindow && c.window == 0 {
		return out
	}
	return append(out, c)
}

// surgeDrainBoundedConfigs is the CI set: the reference shape under both
// timings, three leaving patterns and both placed moments; a seeded sample
// over the other shapes; one pair whose kubelet never returns.
func surgeDrainBoundedConfigs() []surgeDrainConfig {
	var out []surgeDrainConfig
	for _, staggered := range []bool{false, true} {
		for _, leaving := range []surgeLeaving{leaveTogether, leaveOneByOne, leaveOneUnreported} {
			for _, moment := range []surgeMoment{momentInWindow, momentInTermination} {
				out = surgeDrainAdd(out, surgeDrainConfig{pods: 2, instances: 3, grace: 40 * time.Second, leaving: leaving, staggered: staggered, window: 90, moment: moment})
			}
		}
	}
	rng := rand.New(rand.NewSource(20261111))
	graces := []time.Duration{0, 10 * time.Second, 30 * time.Second, 60 * time.Second}
	for k := 0; k < 44; k++ {
		shape := surgeDrainShapes[k%len(surgeDrainShapes)]
		leaving := []surgeLeaving{leaveTogether, leaveOneByOne, leaveOneUnreported}[rng.Intn(3)]
		moment := []surgeMoment{momentInWindow, momentInTermination, momentNever}[rng.Intn(3)]
		window := []int32{0, 60}[rng.Intn(2)]
		out = surgeDrainAdd(out, surgeDrainConfig{pods: shape[1], instances: shape[0], grace: graces[rng.Intn(len(graces))], leaving: leaving,
			staggered: rng.Intn(2) == 0, window: window, moment: moment})
	}
	return surgeDrainAdd(out, surgeDrainConfig{pods: 2, instances: 2, grace: 30 * time.Second, leaving: leaveOneLost, staggered: false, window: 0, moment: momentInTermination})
}

// surgeDrainFullConfigs is the grid of the full mode.
func surgeDrainFullConfigs() []surgeDrainConfig {
	var out []surgeDrainConfig
	seed := int64(1)
	for _, pods := range []int32{1, 2, 3, 4, 6, 8} {
		for _, instances := range []int32{1, 2, 3, 4} {
			for _, grace := range []time.Duration{0, 10 * time.Second, 30 * time.Second, 60 * time.Second} {
				for _, leaving := range []surgeLeaving{leaveTogether, leaveOneByOne, leaveOneUnreported, leaveOneLost} {
					shape := surgeDrainConfig{pods: pods, instances: instances, grace: grace, leaving: leaving}
					out = surgeDrainShapeConfigs(out, shape, &seed)
				}
			}
		}
	}
	return out
}

// surgeDrainShapeConfigs adds one shape's configurations: both timings,
// both windows, the three placed moments and a seeded random one. A pair
// whose kubelet never returns runs with a grace, no window and no random
// moment.
func surgeDrainShapeConfigs(out []surgeDrainConfig, shape surgeDrainConfig, seed *int64) []surgeDrainConfig {
	for _, staggered := range []bool{false, true} {
		for _, window := range []int32{0, 60} {
			if shape.leaving == leaveOneLost && (shape.grace == 0 || window != 0) {
				continue
			}
			c := shape
			c.staggered, c.window = staggered, window
			for _, moment := range []surgeMoment{momentInWindow, momentInTermination, momentNever} {
				c.moment = moment
				out = surgeDrainAdd(out, c)
			}
			if shape.leaving != leaveOneLost {
				*seed++
				c.moment, c.seed = momentRandom, *seed
				out = surgeDrainAdd(out, c)
			}
		}
	}
	return out
}

// surgeRefTimings is what a reference run of a shape measures on its first
// pair, as offsets from the pair's open: when the replacement set was
// Ready, when the first old pod was asked to leave, when the last was gone.
type surgeRefTimings struct {
	ready, drain, gone time.Duration
}

// surgeFinding is one picture the model read.
type surgeFinding struct {
	message string
	state   string
}

// surgeDrainWorld is one configuration's world on the recovery harness.
type surgeDrainWorld struct {
	t       *testing.T
	cfg     surgeDrainConfig
	h       *recoveryHarness
	timeout time.Duration

	ticks, passes, probes int
	seen                  map[string]struct{}
	counts                map[string]int
	findings              map[string]surgeFinding
	// prev is each row's fingerprint after the previous pass while its
	// deadline stood passed; standing counts the passes it stood.
	prev     map[string]string
	standing map[string]int
	// longest is the longest a passed deadline stood with nothing named.
	longest time.Duration
	// unreported names the old pod whose kubelet stopped reporting, and
	// unreportedAt the pass it did.
	unreported   string
	unreportedAt int
	// spread remembers the old pods whose termination ends were spread
	// one pass apart.
	spread map[string]bool
	// classStates counts, per finding class, the row states it was read on.
	classStates map[string]map[workloadtypes.RowState]int
}

func newSurgeDrainWorld(t *testing.T, cfg surgeDrainConfig, timeout time.Duration) *surgeDrainWorld {
	t.Helper()
	h := newRecoveryHarnessFor(t, cfg.pods > 1, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(4096)
	h.workers = cfg.pods - 1
	h.replicas = cfg.instances
	maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          workloadtypes.UpdateStrategySurgeThenDrain,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: timeout}
	h.minReadySeconds = cfg.window
	h.atomicStatus = true
	h.podGrace = cfg.grace
	h.routed = true
	h.stepFloor, h.stepCap = surgeDrainStep, surgeDrainStep
	h.setTarget(h.revV1, goodImage)
	w := &surgeDrainWorld{
		t: t, cfg: cfg, h: h, timeout: timeout,
		seen: map[string]struct{}{}, counts: map[string]int{}, findings: map[string]surgeFinding{},
		prev: map[string]string{}, standing: map[string]int{}, spread: map[string]bool{},
		classStates: map[string]map[workloadtypes.RowState]int{},
	}
	if !h.run(40+10*int(cfg.instances), func() bool { return w.settledOn(h.revV1.Name) }) {
		h.dumpState("initial create")
		t.Fatalf("[%s] the initial create never settled on the first revision", cfg)
	}
	h.events, h.holds, h.heldWarnings, h.failedWarnings = nil, nil, nil, nil
	return w
}

// allPods lists every pod of the Component, the terminating ones included,
// by Instance index.
func (w *surgeDrainWorld) allPods() map[int32][]*corev1.Pod {
	w.t.Helper()
	list := &corev1.PodList{}
	if err := w.h.c.List(w.h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	out := map[int32][]*corev1.Pod{}
	for i := range list.Items {
		pod := &list.Items[i]
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			out[idx] = append(out[idx], pod)
		}
	}
	for _, pods := range out {
		sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })
	}
	return out
}

// settledOn reports whether every Instance serves whole on rev with no
// operation open, whichever indices the rows hold.
func (w *surgeDrainWorld) settledOn(rev string) bool {
	rows := w.h.irStatuses()
	if int32(len(rows)) != w.cfg.instances {
		return false
	}
	for _, s := range rows {
		if s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != rev {
			return false
		}
		pods := w.h.podsOf(s.Index)
		if int32(len(pods)) != w.cfg.pods {
			return false
		}
		for _, pod := range pods {
			if !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
				return false
			}
		}
	}
	return true
}

// staggerHook is the default scheduler's timing: a worker the kubelet has
// not seen yet is refused by the scheduler model for one pass and placed
// on the next, so a gang's members come up one pass apart.
func (w *surgeDrainWorld) staggerHook(pods map[int32][]*corev1.Pod) {
	if !w.cfg.staggered || w.cfg.pods == 1 {
		return
	}
	h := w.h
	if h.unplaceable == nil {
		h.unplaceable = map[string]bool{}
	}
	for _, set := range pods {
		for _, pod := range set {
			if pod.Labels[query.LabelRunner] != "worker" || pod.DeletionTimestamp != nil {
				continue
			}
			_, _, refused := workloadtypes.PodUnschedulable(pod)
			switch {
			case pod.Status.Phase == "" && !h.unplaceable[pod.Name]:
				h.unplaceable[pod.Name] = true
			case refused && h.unplaceable[pod.Name]:
				delete(h.unplaceable, pod.Name)
			}
		}
	}
}

// leavingHook shapes how the old pods leave once the engine has deleted
// them: their termination ends spread one pass apart, or one member's
// kubelet not reporting for a while or for good. The first old pod seen
// leaving decides which member it is.
func (w *surgeDrainWorld) leavingHook(pods map[int32][]*corev1.Pod) {
	h := w.h
	if w.cfg.leaving == leaveOneUnreported && w.unreported != "" && w.passes-w.unreportedAt >= surgeDrainUnreportedPasses {
		delete(h.kubeletGone, w.unreported)
	}
	for _, set := range pods {
		var leaving []*corev1.Pod
		for _, pod := range set {
			if pod.DeletionTimestamp != nil && !w.spread[pod.Name] {
				leaving = append(leaving, pod)
			}
		}
		if len(leaving) == 0 {
			continue
		}
		for k, pod := range leaving {
			w.spread[pod.Name] = true
			switch w.cfg.leaving {
			case leaveOneByOne:
				if until, ok := h.terminatingUntil[pod.Name]; ok {
					h.terminatingUntil[pod.Name] = until.Add(time.Duration(k) * surgeDrainStep)
				}
			case leaveOneUnreported, leaveOneLost:
				if w.unreported == "" {
					w.unreported, w.unreportedAt = pod.Name, w.passes
					h.kubeletGone[pod.Name] = true
				}
			}
		}
	}
}

// tick runs the hooks, one pass of the engine and the probe, and moves the
// clock one requeue.
func (w *surgeDrainWorld) tick() {
	w.t.Helper()
	pods := w.allPods()
	w.staggerHook(pods)
	w.leavingHook(pods)
	w.h.hold, w.h.verdict = nil, nil
	if _, err := w.h.pass(); err != nil {
		w.note("error", "Reconcile returned an error: %v", err)
	}
	w.passes++
	w.h.clk.Step(surgeDrainStep)
	w.ticks++
	w.probe()
}

// note records one picture under its class; the first of a class is kept
// as the example.
func (w *surgeDrainWorld) note(class, format string, args ...any) {
	w.counts[class]++
	if _, ok := w.findings[class]; !ok {
		w.findings[class] = surgeFinding{message: fmt.Sprintf(format, args...), state: w.picture()}
	}
}

// picture is the rows and the pods in one line.
func (w *surgeDrainWorld) picture() string {
	var parts []string
	for _, s := range w.h.irStatuses() {
		op := "-"
		if s.Operation != nil {
			dl := "none"
			if !s.Operation.Deadline.IsZero() {
				dl = s.Operation.Deadline.Time.Sub(w.h.clk.Now()).Round(time.Second).String()
			}
			surge := ""
			if s.Operation.SurgeIndex != nil {
				surge = fmt.Sprintf(" surge=%d", *s.Operation.SurgeIndex)
			}
			op = fmt.Sprintf("%s/%s deadline=%s waiting=%q%s", s.Operation.Type, s.Operation.Step, dl, s.Operation.Waiting, surge)
		}
		parts = append(parts, fmt.Sprintf("row %d %s on %s: %s", s.Index, s.Phase, w.short(s.RunningRevision), op))
	}
	for idx, set := range w.allPods() {
		for _, pod := range set {
			state := "running"
			switch {
			case pod.DeletionTimestamp != nil:
				state = "terminating"
			case podConditionTrue(pod, corev1.PodReady) && podreadiness.IsServing(pod):
				state = "serving"
			case podreadiness.HeldNotServingBy(pod, podreadiness.WriterUpdateSurgeDrain):
				state = "unrouted"
			}
			parts = append(parts, fmt.Sprintf("pod %d/%s %s %s", idx, pod.Name, w.short(pod.Labels[query.LabelRevisionHash]), state))
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, "; ")
}

func (w *surgeDrainWorld) short(rev string) string {
	if len(rev) > 12 {
		return rev[len(rev)-8:]
	}
	return rev
}

// surgeRowFingerprint is what counts as the engine acting on a row: its
// phase, revision, attempt, step, waiting token, deadline and partner.
func surgeRowFingerprint(s workloadtypes.InstanceStatus) string {
	if s.Operation == nil {
		return fmt.Sprintf("%d/%s/%s/-", s.Index, s.Phase, s.RunningRevision)
	}
	surge := int32(-1)
	if s.Operation.SurgeIndex != nil {
		surge = *s.Operation.SurgeIndex
	}
	return fmt.Sprintf("%d/%s/%s/%s/%s/%q/%d/%d", s.Index, s.Phase, s.RunningRevision, s.Operation.ID, s.Operation.Step, s.Operation.Waiting, s.Operation.Deadline.Unix(), surge)
}

// stateKey is the rows and the pods in one string, for counting states.
func (w *surgeDrainWorld) stateKey(rows []workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod) string {
	var parts []string
	for _, s := range rows {
		parts = append(parts, surgeRowFingerprint(s))
	}
	for idx, set := range pods {
		for _, pod := range set {
			parts = append(parts, fmt.Sprintf("%d/%s/%s/%t/%t/%t", idx, pod.Name, w.short(pod.Labels[query.LabelRevisionHash]),
				pod.DeletionTimestamp != nil, podConditionTrue(pod, corev1.PodReady), podreadiness.IsServing(pod)))
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, "|")
}

// pairPodsOfSource splits the pods of a source Instance's pair: the old
// pods are the source index's pods off the target revision; the
// replacement's are the surge index's pods for a gang, and the source
// index's pods on the target revision for a single pod.
func (w *surgeDrainWorld) pairPodsOfSource(source workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod) (old, replacement []*corev1.Pod) {
	for _, pod := range pods[source.Index] {
		if w.onTarget(pod) && (source.Operation == nil || source.Operation.SurgeIndex == nil) {
			replacement = append(replacement, pod)
			continue
		}
		if !w.onTarget(pod) {
			old = append(old, pod)
		}
	}
	if source.Operation != nil && source.Operation.SurgeIndex != nil {
		replacement = pods[*source.Operation.SurgeIndex]
	}
	return old, replacement
}

// onTarget reports whether the pod runs the target revision, by the hash
// its label carries.
func (w *surgeDrainWorld) onTarget(pod *corev1.Pod) bool {
	return query.RevisionFromPod(pod).Same(query.RevisionFromName(w.h.target.Name))
}

// pairPods finds the pair a surge row belongs to: a source names its
// replacement through its surge index or its own target-revision pod; a
// replacement row is named by the source whose surge index it is.
func (w *surgeDrainWorld) pairPods(row workloadtypes.InstanceStatus, rows []workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod) (old, replacement []*corev1.Pod, ok bool) {
	op := row.Operation
	if op == nil || op.Type != workloadtypes.InstanceOperationUpdate {
		return nil, nil, false
	}
	switch op.Step {
	case workloadtypes.UpdateStepGangSurgeTarget, workloadtypes.UpdateStepGangSurgeTargetCleanup:
		for _, s := range rows {
			if s.Operation != nil && s.Operation.SurgeIndex != nil && *s.Operation.SurgeIndex == row.Index {
				old, replacement = w.pairPodsOfSource(s, pods)
				return old, replacement, true
			}
		}
		return nil, pods[row.Index], true
	case workloadtypes.UpdateStepSurge, workloadtypes.UpdateStepSurgeDrain, workloadtypes.UpdateStepSurgeDrainSettle:
		old, replacement = w.pairPodsOfSource(row, pods)
		return old, replacement, true
	}
	return nil, nil, false
}

// waitKind names what the pair waits on, read off its pods: the old pods
// terminating, the old pods out of rotation before their delete, the
// replacement serving while the source still serves (the readiness
// window), the promote with no old pod left, or a replacement not yet
// Ready.
func surgeWaitKind(old, replacement []*corev1.Pod) string {
	for _, pod := range old {
		if pod.DeletionTimestamp != nil {
			return "old-pods-terminating"
		}
	}
	for _, pod := range old {
		if podreadiness.HeldNotServingBy(pod, podreadiness.WriterUpdateSurgeDrain) {
			return "old-pods-unrouted"
		}
	}
	if len(replacement) > 0 && surgeAllServing(replacement) {
		if len(old) == 0 {
			return "promote-pending"
		}
		return "window"
	}
	return "replacement-not-ready"
}

func surgeAllServing(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || !podConditionTrue(pod, corev1.PodReady) || !podreadiness.IsServing(pod) {
			return false
		}
	}
	return len(pods) > 0
}

func surgeAnyTerminating(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			return true
		}
	}
	return false
}

// probe reads the rows after a pass: a row past its deadline with no
// waiting token and no rollout hold must have changed since the previous
// pass; the budgets hold; no old pod leaves before its replacement serves.
func (w *surgeDrainWorld) probe() {
	w.t.Helper()
	rows := w.h.irStatuses()
	pods := w.allPods()
	w.seen[w.stateKey(rows, pods)] = struct{}{}
	passAt := w.h.clk.Now().Add(-surgeDrainStep)
	hold := w.h.hold != nil
	live := map[string]bool{}
	for _, s := range rows {
		op := s.Operation
		if op == nil {
			continue
		}
		key := fmt.Sprintf("%d/%s", s.Index, op.ID)
		old, replacement, isPair := w.pairPods(s, rows, pods)
		if op.Deadline.IsZero() {
			if op.Waiting == "" && !hold && s.Phase != workloadtypes.InstancePhaseFailed && !surgeAnyTerminating(old) {
				w.note("no-clock-without-reason", "row %d (%s) carries no deadline, no waiting token and no rollout hold while %s", s.Index, workloadtypes.StateOf(&s), surgeWaitKind(old, replacement))
			}
			continue
		}
		if !passAt.After(op.Deadline.Time) || op.Waiting != "" || hold {
			continue
		}
		w.probes++
		fp := surgeRowFingerprint(s)
		live[key] = true
		if w.prev[key] == fp {
			wait := "not-a-surge-row"
			if isPair {
				wait = surgeWaitKind(old, replacement)
			}
			w.readStandingRow(s, key, wait, passAt.Sub(op.Deadline.Time))
		}
		w.prev[key] = fp
	}
	for key := range w.prev {
		if !live[key] {
			delete(w.prev, key)
			delete(w.standing, key)
		}
	}
	w.checkBudgets(rows, pods)
}

// readStandingRow records a row that stood a full pass past its deadline
// with nothing named: the class names what the pair waits on, and a pair
// held for good by a kubelet that never reports again is a class of its
// own.
func (w *surgeDrainWorld) readStandingRow(s workloadtypes.InstanceStatus, key, wait string, stood time.Duration) {
	w.standing[key]++
	if stood > w.longest {
		w.longest = stood
	}
	class := "deadline-without-reason/" + wait
	w.note(class, "row %d (%s) passed its deadline %s ago, carries no waiting token, the Component carries no rollout hold, and the pass changed nothing on it while %s",
		s.Index, workloadtypes.StateOf(&s), stood.Round(time.Second), wait)
	if w.classStates[class] == nil {
		w.classStates[class] = map[workloadtypes.RowState]int{}
	}
	w.classStates[class][workloadtypes.StateOf(&s)]++
	if w.cfg.leaving == leaveOneLost && w.unreported != "" && stood > w.cfg.grace+6*surgeDrainStep {
		w.note("deadline-passed-nothing-moves/lost-kubelet", "row %d (%s) has stood %s past its deadline while %s waits on a kubelet that never reports again",
			s.Index, workloadtypes.StateOf(&s), stood.Round(time.Second), w.unreported)
	}
}

// checkBudgets: never more than one gang beside the fleet, and no old pod
// asked to leave while its replacement does not serve whole.
func (w *surgeDrainWorld) checkBudgets(rows []workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod) {
	var running int32
	for _, set := range pods {
		for _, pod := range set {
			if pod.DeletionTimestamp == nil {
				running++
			}
		}
	}
	if running > (w.cfg.instances+1)*w.cfg.pods {
		w.note("surge-budget", "%d pods run for %d Instances of %d pods at a surge of one", running, w.cfg.instances, w.cfg.pods)
	}
	for _, s := range rows {
		if s.Operation == nil || s.Operation.Type != workloadtypes.InstanceOperationUpdate {
			continue
		}
		if s.Operation.Step != workloadtypes.UpdateStepSurge && s.Operation.Step != workloadtypes.UpdateStepSurgeDrain {
			continue
		}
		old, replacement := w.pairPodsOfSource(s, pods)
		if surgeAnyTerminating(old) && !surgeAllServing(replacement) {
			w.note("old-pods-deleted-before-replacement-serves", "row %d (%s): an old pod is terminating while its replacement set does not serve whole", s.Index, workloadtypes.StateOf(&s))
		}
	}
}

// surgeRefProbe measures the first pair of a reference run: the pass its
// replacement set was serving whole, the pass its old pods left rotation,
// the pass the first was terminating, and the pass the last was gone.
type surgeRefProbe struct {
	source                       int32
	opened                       metav1.Time
	ready, unrouted, drain, gone time.Time
}

// firstPair reads the first row that opened an Update attempt.
func (p *surgeRefProbe) firstPair(rows []workloadtypes.InstanceStatus) bool {
	if p.source >= 0 {
		return true
	}
	for _, s := range rows {
		if s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate {
			p.source, p.opened = s.Index, s.Operation.StartedAt
			return true
		}
	}
	return false
}

// pairPods splits the first pair's pods; once its source row is gone the
// old pods are the source index's pods off the target revision.
func (p *surgeRefProbe) pairPods(w *surgeDrainWorld, rows []workloadtypes.InstanceStatus, pods map[int32][]*corev1.Pod) (old, replacement []*corev1.Pod) {
	for _, s := range rows {
		if s.Index == p.source && s.Operation != nil {
			old, replacement = w.pairPodsOfSource(s, pods)
		}
	}
	if len(old) == 0 && len(replacement) == 0 {
		for _, pod := range pods[p.source] {
			if !w.onTarget(pod) {
				old = append(old, pod)
			}
		}
	}
	return old, replacement
}

// observe records the pass's moments, each once.
func (p *surgeRefProbe) observe(w *surgeDrainWorld, passAt time.Time) {
	rows := w.h.irStatuses()
	pods := w.allPods()
	if !p.firstPair(rows) {
		return
	}
	old, replacement := p.pairPods(w, rows, pods)
	if p.ready.IsZero() && int32(len(replacement)) == w.cfg.pods && surgeAllServing(replacement) {
		p.ready = passAt
	}
	if p.unrouted.IsZero() && surgeWaitKind(old, replacement) == "old-pods-unrouted" {
		p.unrouted = passAt
	}
	if p.drain.IsZero() && surgeAnyTerminating(old) {
		p.drain = passAt
	}
	if (!p.drain.IsZero() || !p.unrouted.IsZero()) && p.gone.IsZero() && len(old) == 0 {
		p.gone = passAt
	}
}

// complete reports whether every moment was measured; with no grace the
// old pods vanish on the delete pass, one pass after they left rotation.
func (p *surgeRefProbe) complete() bool {
	if p.drain.IsZero() && !p.unrouted.IsZero() {
		p.drain = p.unrouted.Add(surgeDrainStep)
	}
	return !p.opened.IsZero() && !p.ready.IsZero() && !p.drain.IsZero() && !p.gone.IsZero()
}

// surgeReference runs the shape with a deadline past every wait and the
// old pods leaving together, and measures the first pair.
func surgeReference(t *testing.T, cfg surgeDrainConfig) surgeRefTimings {
	t.Helper()
	ref := cfg
	ref.leaving, ref.moment = leaveTogether, momentNever
	w := newSurgeDrainWorld(t, ref, surgeDrainLongTimeout)
	w.h.pushRevision(fixedImage)
	p := surgeRefProbe{source: -1}
	for i := 0; i < surgeDrainTickBudget && p.gone.IsZero(); i++ {
		w.tick()
		p.observe(w, w.h.clk.Now().Add(-surgeDrainStep))
	}
	if !p.complete() {
		w.h.dumpState("reference")
		t.Fatalf("[%s] the reference run measured no pair: opened=%v ready=%v unrouted=%v drain=%v gone=%v; %s", cfg, p.opened.Time, p.ready, p.unrouted, p.drain, p.gone, w.picture())
	}
	return surgeRefTimings{ready: p.ready.Sub(p.opened.Time), drain: p.drain.Sub(p.opened.Time), gone: p.gone.Sub(p.opened.Time)}
}

// surgeTimeoutFor places the deadline by the reference timings: in the
// middle of the readiness window, in the middle of the old pods'
// termination, past everything, or at a seeded offset between the
// replacement's readiness and the pair's end.
func surgeTimeoutFor(cfg surgeDrainConfig, ref surgeRefTimings) time.Duration {
	switch cfg.moment {
	case momentInWindow:
		return ref.ready + time.Duration(cfg.window)*time.Second/2
	case momentInTermination:
		return ref.drain + time.Second + cfg.grace/2
	case momentRandom:
		rng := rand.New(rand.NewSource(cfg.seed))
		span := ref.gone + 30*time.Second - ref.ready
		return ref.ready + time.Second + time.Duration(rng.Int63n(int64(span)))
	}
	return surgeDrainLongTimeout
}

// playOut pushes the target revision and runs the roll to its end: every
// Instance on the target with no row open, held twice over; or the bound.
func (w *surgeDrainWorld) playOut() {
	w.t.Helper()
	w.h.pushRevision(fixedImage)
	target := w.h.target.Name
	settled := 0
	for i := 0; i < surgeDrainTickBudget; i++ {
		if w.settledOn(target) {
			settled++
			if settled >= 2 {
				return
			}
		} else {
			settled = 0
		}
		if w.cfg.leaving == leaveOneLost && w.unreported != "" && w.passes-w.unreportedAt > int(w.cfg.grace/surgeDrainStep)+24 {
			w.note("roll-waits-on-a-lost-kubelet", "the roll stands while %s waits on a kubelet that never reports again: %s", w.unreported, w.picture())
			return
		}
		w.tick()
	}
	if !w.settledOn(target) {
		w.note("roll-did-not-finish", "after %d passes the roll stands: %s", w.passes, w.picture())
	}
}

// knownSurgeDrainClasses are the finding classes the model shows on the
// current engine, each with the picture behind it. A finding in a known class is
// reported and does not fail the run; a change of behaviour removes its entry and the lock
// test that holds the picture.
var knownSurgeDrainClasses = map[string]string{
	"deadline-without-reason/old-pods-terminating": "a surge pair's deadline is written once at the pair's open and never moved by a step advance (by design: one InstanceReadyTimeout covers the create, the readiness and the drain); once the replacement serves the escalation leaves the pair alone (by design: a pod set that serves whole is never written Failed), and no token names the old pods' termination, so both rows show a passed deadline with nothing named while the old pods leave (held by TestSurgeDrainDeadline_ThePairShowsAPassedDeadlineWhileTheOldGangLeaves)",
	"deadline-without-reason/old-pods-unrouted":    "the same pair between the drain claim and the delete: the old pods are out of rotation, the delete waits on the endpoint controller, and nothing on the rows names it",
	"deadline-without-reason/promote-pending":      "the one pass between the last old pod's removal and the promote: the delete changed the pods, not the rows, so both rows stand one pass past their deadline with nothing old left and the replacement serving, and the next pass promotes (only with no termination grace, where the pod is gone before the probe reads the pass)",
	"deadline-passed-nothing-moves/lost-kubelet":   "a drain that waits on a kubelet that never reports again holds the pair for good with nothing named",
	"roll-waits-on-a-lost-kubelet":                 "the same wait read at the end of the run: without a force-delete policy the roll stands until the node returns",
}

// surgeDrainResult is what one configuration's run found.
type surgeDrainResult struct {
	cfg                           surgeDrainConfig
	timeout                       time.Duration
	ref                           surgeRefTimings
	states, ticks, passes, probes int
	counts                        map[string]int
	findings                      map[string]surgeFinding
	longest                       time.Duration
	took                          time.Duration
}

// surgeDrainExplore runs the configurations keep admits, one subtest per
// configuration in parallel, and reports every class, failing on the
// classes that are not known.
func surgeDrainExplore(t *testing.T, keep func(surgeDrainConfig) bool) {
	t.Helper()
	full := os.Getenv(surgeDrainFullEnv) == "full"
	only := os.Getenv(surgeDrainOnlyEnv)
	var configs []surgeDrainConfig
	for _, cfg := range surgeDrainConfigs(full) {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			configs = append(configs, cfg)
		}
	}
	results := make([]surgeDrainResult, len(configs))
	start := time.Now()
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				ref := surgeReference(t, cfg)
				timeout := surgeTimeoutFor(cfg, ref)
				w := newSurgeDrainWorld(t, cfg, timeout)
				w.playOut()
				results[i] = surgeDrainResult{cfg: cfg, timeout: timeout, ref: ref, states: len(w.seen), ticks: w.ticks, passes: w.passes, probes: w.probes,
					counts: w.counts, findings: w.findings, longest: w.longest, took: time.Since(began)}
			})
		}
	})
	reportSurgeDrain(t, results, time.Since(start))
}

type surgeExample struct {
	cfg     surgeDrainConfig
	finding surgeFinding
}

// reportSurgeDrain logs every configuration and every class with its
// first pictures, and fails on a class that is not known.
func reportSurgeDrain(t *testing.T, results []surgeDrainResult, took time.Duration) {
	t.Helper()
	var states, ticks, passes, probes int
	var longest time.Duration
	classes := map[string]int{}
	configurations := map[string]int{}
	examples := map[string][]surgeExample{}
	for n, res := range results {
		states += res.states
		ticks += res.ticks
		passes += res.passes
		probes += res.probes
		if res.longest > longest {
			longest = res.longest
		}
		var parts []string
		for class, c := range res.counts {
			classes[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: timeout %s (ready %s, drain %s, gone %s), %d states, %d ticks, %d probes, longest unnamed %s, %s: %s",
			n+1, len(results), res.cfg, res.timeout, res.ref.ready, res.ref.drain, res.ref.gone, res.states, res.ticks, res.probes, res.longest.Round(time.Second), res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			configurations[class]++
			if len(examples[class]) < 4 {
				examples[class] = append(examples[class], surgeExample{cfg: res.cfg, finding: f})
			}
		}
	}
	names := make([]string, 0, len(classes))
	for class := range classes {
		names = append(names, class)
	}
	sort.Strings(names)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d probes, longest unnamed deadline %s, %s", len(results), states, ticks, passes, probes, longest.Round(time.Second), took.Round(time.Second))
	for _, class := range names {
		t.Logf("%s: %d states in %d configurations", class, classes[class], configurations[class])
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.state)
		}
		if known := knownSurgeDrainClasses[class]; known != "" {
			t.Logf("  known: %s", known)
			continue
		}
		t.Errorf("%s: %d states (first: %s: %s)", class, classes[class], examples[class][0].cfg, examples[class][0].finding.message)
	}
}

// TestSurgeDrainDeadline_APassedDeadlineIsNamedOrActedOn explores every
// configuration: under every shape, grace, leaving pattern, scheduler
// timing and window, a surge pair whose deadline passes
// after its replacement serves names the wait on its rows, carries a
// rollout hold, or moves within one pass; the budgets hold; the roll
// finishes unless a kubelet never returns.
func TestSurgeDrainDeadline_APassedDeadlineIsNamedOrActedOn(t *testing.T) {
	surgeDrainExplore(t, func(surgeDrainConfig) bool { return true })
}

// TestSurgeDrainDeadline_ThePairShowsAPassedDeadlineWhileTheOldGangLeaves
// holds the current reading of the model's finding. Three gangs of two under
// SurgeThenDrain at a surge of one, a readiness window of 90 s, the old
// pods owed 40 s of termination grace, InstanceReadyTimeout placed inside
// the first pair's termination (for example 180 s against a
// replacement Ready after about 90 s and a 90 s window). Both rows
// of the pair, the old gang's at Update/SurgeDrain and the new gang's at
// Update/GangSurgeTarget, show the deadline passed for the length of the
// termination with no waiting token and no rollout hold, and the roll
// finishes. A change that names the wait makes this test fail: remove the
// known class and this lock with it.
func TestSurgeDrainDeadline_ThePairShowsAPassedDeadlineWhileTheOldGangLeaves(t *testing.T) {
	cfg := surgeDrainConfig{pods: 2, instances: 3, grace: 40 * time.Second, leaving: leaveTogether, window: 90, moment: momentInTermination}
	ref := surgeReference(t, cfg)
	w := newSurgeDrainWorld(t, cfg, surgeTimeoutFor(cfg, ref))
	w.playOut()
	for _, class := range []string{"error", "roll-did-not-finish", "surge-budget", "old-pods-deleted-before-replacement-serves"} {
		if w.counts[class] > 0 {
			t.Fatalf("%s: %s", class, w.findings[class].message)
		}
	}
	const class = "deadline-without-reason/old-pods-terminating"
	if w.counts[class] == 0 {
		t.Fatalf("the picture moved: no row stood past its deadline unnamed while the old gang left; if the rows now name the wait, remove the known class and this lock; classes: %v", w.counts)
	}
	for _, state := range []workloadtypes.RowState{workloadtypes.StateUpdateSurgeDrain, workloadtypes.StateUpdateGangSurgeTarget} {
		if w.classStates[class][state] == 0 {
			t.Fatalf("the picture moved: the %s row no longer stands past its deadline unnamed (%v); if it names the wait now, remove the known class and this lock", state, w.classStates[class])
		}
	}
	t.Logf("the pair stood %s past its deadline with nothing named while the old gang left; %d states, %d probes: %s", w.longest.Round(time.Second), len(w.seen), w.probes, w.findings[class].message)
}

// windowWaitCoverage counts the pair rows standing past their deadline
// while the pair waits on the readiness window — the replacement serves
// whole and the old pods still serve — and how many of them name the
// window's token.
func (w *surgeDrainWorld) windowWaitCoverage() (waited, named int) {
	rows := w.h.irStatuses()
	pods := w.allPods()
	passAt := w.h.clk.Now().Add(-surgeDrainStep)
	for _, s := range rows {
		op := s.Operation
		if op == nil || op.Deadline.IsZero() || !passAt.After(op.Deadline.Time) {
			continue
		}
		old, replacement, isPair := w.pairPods(s, rows, pods)
		if !isPair || surgeWaitKind(old, replacement) != "window" {
			continue
		}
		waited++
		if op.Waiting == workloadtypes.WaitingReasonReadinessWindow {
			named++
		}
	}
	return waited, named
}

// TestSurgeDrainDeadline_ThePairNamesTheReadinessWindowWhileItHolds names
// the wait the window half of a surge stands behind. Three gangs of two
// under SurgeThenDrain at a surge of one, a readiness window of 90 s, the
// old pods owed 40 s of termination grace, InstanceReadyTimeout placed in
// the middle of the first pair's window (for example 135 s against a
// replacement Ready after about 90 s). From the pass the replacement set
// serves whole until the drain claim, both rows of the pair, the old
// gang's at Update/Surge and the new gang's at Update/GangSurgeTarget,
// carry the window's waiting token, and the roll finishes. The test fails
// when either row of the pair lacks that token.
func TestSurgeDrainDeadline_ThePairNamesTheReadinessWindowWhileItHolds(t *testing.T) {
	cfg := surgeDrainConfig{pods: 2, instances: 3, grace: 40 * time.Second, leaving: leaveTogether, window: 90, moment: momentInWindow}
	ref := surgeReference(t, cfg)
	w := newSurgeDrainWorld(t, cfg, surgeTimeoutFor(cfg, ref))
	w.h.pushRevision(fixedImage)
	target := w.h.target.Name
	settled := 0
	var waited, named int
	for i := 0; i < surgeDrainTickBudget; i++ {
		if w.settledOn(target) {
			settled++
			if settled >= 2 {
				break
			}
		} else {
			settled = 0
		}
		w.tick()
		n, namedNow := w.windowWaitCoverage()
		waited, named = waited+n, named+namedNow
	}
	if !w.settledOn(target) {
		t.Fatalf("the roll never settled on the target: %s", w.picture())
	}
	for _, class := range []string{"error", "surge-budget", "old-pods-deleted-before-replacement-serves"} {
		if w.counts[class] > 0 {
			t.Fatalf("%s: %s", class, w.findings[class].message)
		}
	}
	if waited == 0 {
		t.Fatalf("the story never staged: no row stood past its deadline while its pair waited on the window; classes: %v", w.counts)
	}
	if named != waited {
		t.Fatalf("the window wait stands unnamed: %d of %d window waits name no token; classes: %v", waited-named, waited, w.counts)
	}
	t.Logf("both rows named the window on %d waits past the deadline; %d states, %d probes", waited, len(w.seen), w.probes)
}
