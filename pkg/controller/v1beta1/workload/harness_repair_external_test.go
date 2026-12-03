package workload_test

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	types "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// observe runs the checks that compare two moments after every pass.
func (w *repairWorld) observe(n *repairNode, h *recoveryHarness) {
	rows := h.irStatuses()
	live := h.livePods()
	byIdx := map[int32][]*corev1.Pod{}
	for _, pod := range live {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			byIdx[idx] = append(byIdx[idx], pod)
		}
	}
	// A repair opened on a promoted set whose runner restarted must carry
	// the record that lets the rebuilt set's death read as a loop.
	for _, s := range rows {
		if s.Phase != workloadtypes.InstancePhaseRestarting || s.Operation == nil || !strings.Contains(s.Operation.Reason, "restarted after Ready") {
			continue
		}
		if s.LastFailure == nil || s.LastFailure.ContainerName == "" {
			class := "rebuild-without-record"
			if s.LastFailure != nil && waitReason(s.LastFailure.Reason) {
				// A wait that landed on the repair wrote its reading over
				// the exit record; the lock
				// TestRepair_AWaitDuringARebuildKeepsTheRunnersExitRecord
				// locks in the waits that must leave the record in place.
				class = "known-wait-replaced-exit-record"
			}
			n.found = append(n.found, repairFinding{class: class,
				message: fmt.Sprintf("Instance %d is being rebuilt for %q with no failure record naming its runner (record: %s, wait: %q)", s.Index, s.Operation.Reason, terminationText(s.LastFailure), s.Operation.Waiting)})
		}
	}
	// No pod of a revision whose retry record holds is built after the hold.
	for _, b := range h.blocks {
		if b.State != workloadtypes.RetryBlockHeld {
			continue
		}
		hash := query.RevisionFromName(b.TargetRevision).Hash()
		onRevision := map[types.UID]bool{}
		for _, pod := range live {
			if pod.Labels[query.LabelRevisionHash] == hash {
				onRevision[pod.UID] = true
			}
		}
		seen := n.mem.heldSeen[b.TargetRevision]
		if seen == nil {
			// An attempt admitted before the hold may still create its
			// pods; its Instance is remembered so they are not read as a
			// fresh start.
			n.mem.heldSeen[b.TargetRevision] = onRevision
			inFlight := map[int32]bool{}
			for _, s := range rows {
				if s.Operation != nil && (s.Operation.TargetRevision == b.TargetRevision || s.TargetRevision == b.TargetRevision) {
					inFlight[s.Index] = true
				}
			}
			n.mem.heldInFlight[b.TargetRevision] = inFlight
			continue
		}
		for _, pod := range live {
			idx, _ := query.InstanceIdxFromLabels(pod)
			if onRevision[pod.UID] && !seen[pod.UID] {
				switch {
				case n.mem.heldInFlight[b.TargetRevision][idx]:
					n.found = append(n.found, repairFinding{class: "attempt-in-flight-finished-after-held",
						message: fmt.Sprintf("pod %s of revision %s was created by an attempt admitted before that revision's retry record held (%d attempts)", pod.Name, w.short(b.TargetRevision), b.AttemptsStarted)})
				case repairOfPromotedSet(rows, idx, b.TargetRevision):
					// A row Ready on the held revision, whose set served
					// between crashes, is repaired at that revision when
					// it loses a pod; the class keeps that repair apart
					// from a pod built fresh under the hold.
					n.found = append(n.found, repairFinding{class: "repair-of-ready-row-under-held-record",
						message: fmt.Sprintf("pod %s of revision %s was rebuilt by the repair of a row that ran that revision after its retry record held (%d attempts)", pod.Name, w.short(b.TargetRevision), b.AttemptsStarted)})
				default:
					n.found = append(n.found, repairFinding{class: "rebuilt-after-held",
						message: fmt.Sprintf("pod %s of revision %s was created after that revision's retry record held (%d attempts)", pod.Name, w.short(b.TargetRevision), b.AttemptsStarted)})
				}
				seen[pod.UID] = true
			}
		}
	}
	// A gang under RecreateInstanceOnPodRestart moves as a whole: a member
	// never joins an incarnation its survivors already run while the gang
	// stands formed. A member re-created while the gang is still being
	// built, by the open create or repair, is reported in a class of its
	// own.
	phases := map[int32]workloadtypes.InstancePhase{}
	for _, s := range rows {
		phases[s.Index] = s.Phase
	}
	if w.cfg.shape.pods > 1 {
		for idx, pods := range byIdx {
			incs := n.mem.gangSeen[idx]
			if incs == nil {
				incs = map[int64]map[types.UID]bool{}
				n.mem.gangSeen[idx] = incs
			}
			for _, pod := range pods {
				inc, ok := query.InstanceIncarnationFromLabels(pod)
				if !ok {
					continue
				}
				uids := incs[inc]
				if uids == nil {
					uids = map[types.UID]bool{}
					incs[inc] = uids
				}
				if uids[pod.UID] {
					continue
				}
				survivor := false
				for _, other := range pods {
					if otherInc, ok := query.InstanceIncarnationFromLabels(other); ok && otherInc == inc && uids[other.UID] {
						survivor = true
					}
				}
				if survivor {
					class := "gang-member-alone"
					switch {
					case w.cfg.policy != v1beta1.InstanceRestartPolicyRecreateInstance:
						class = "gap-filled-under-none"
					case phases[idx] != workloadtypes.InstancePhaseReady:
						class = "gang-member-refilled-while-forming"
					}
					n.found = append(n.found, repairFinding{class: class,
						message: fmt.Sprintf("pod %s joined incarnation %d of Instance %d beside members that already ran it", pod.Name, inc, idx)})
				}
			}
			for _, pod := range pods {
				if inc, ok := query.InstanceIncarnationFromLabels(pod); ok {
					incs[inc][pod.UID] = true
				}
			}
		}
	}
	w.observeCharges(n, h, rows)
}
