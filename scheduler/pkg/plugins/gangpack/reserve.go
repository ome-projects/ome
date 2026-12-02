package gangpack

import (
	"context"
	"fmt"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
)

// Reserve drains one whole node from the gang's domain reservation: this member
// has now been assigned a real node (PreFilter assigned the domain and reserved
// the gang's full capacity there; Filter kept it in-domain), so it becomes live
// occupancy in the snapshot and its reserved slot is handed to the snapshot via
// Place. That transfer is what stops two gangs racing into one domain — the
// reservation holds the not-yet-placed capacity, and draining it as members
// land avoids double-counting against the snapshot. A pod that is not an
// assigned gang member reserves nothing.
func (g *GangPack) Reserve(_ context.Context, state framework.CycleState, _ *v1.Pod, node string) *framework.Status {
	if assignment := readAssignment(state); assignment != nil {
		var siblings []string
		if room := assignment.room; room != nil {
			n := slices.IndexFunc(room.nodes, func(dn domainNode) bool { return dn.node.Name == node })
			if n < 0 || !room.fit(n, 0) {
				return framework.NewStatus(framework.Unschedulable, "the selected node cannot run this pod. Check its resource requests and node requirements")
			}
			siblings = room.siblingNodes(n, assignment.siblings)
			assignment.room = nil
			if len(siblings) == 0 {
				return framework.NewStatus(framework.Unschedulable, "the selected node leaves too little room for the other gang members. Check available capacity in this domain")
			}
			if room.members.wholeDomain {
				siblings = nil
			}
		}
		accepted, drained := g.assignments.PlaceWithNodes(assignment.gang.key, assignment.commitment, node, siblings)
		if !accepted {
			return framework.NewStatus(framework.Unschedulable, "the gang's reservation changed before this pod could take its node. Wait for the scheduler to retry")
		}
		if drained {
			g.clearFailedDomains(assignment.gang)
			g.activateReservationBlocked(assignment.commitment)
		}
	}
	return nil
}

// Unreserve unwinds a gang when one of its members fails to schedule — a Permit
// timeout, or a bind failure after the gate opened. It does two things:
//
//   - releases the domain assignment, so the gang's retry re-runs best-fit
//     instead of reusing a stale commitment (the old domain may no longer be the best, or
//     may be why the member failed);
//   - rejects every sibling still waiting at the gate, so a half-formed gang
//     unwinds together in one shot rather than each member waiting out its own
//     timeout.
//
// It is idempotent: rejected siblings are themselves unreserved, re-entering here,
// but Release and Reject are both safe to repeat. A pod that is not a gang member
// is left alone.
//
// The gang key comes from the pod's OWN pod-group label, not a PodGroup lookup, so
// the assignment and reservation are still released even if the PodGroup was
// deleted mid-flight (which is when Unreserve tends to fire) — otherwise they
// would leak.
func (g *GangPack) Unreserve(_ context.Context, state framework.CycleState, pod *v1.Pod, _ string) {
	assignment := readAssignment(state)
	if assignment == nil {
		return
	}
	g.releaseAttempt(assignment, pod, false)
}

// releaseAttempt drops the attempt's commitment. It reports whether this call
// released it and, with failedDomain, whether the assigned domain was new to
// the gang's failed-domain memory.
func (g *GangPack) releaseAttempt(assignment *assignmentState, pod *v1.Pod, failedDomain bool) (released, newFailedDomain bool) {
	key := assignment.gang.key
	token := assignment.commitment
	// Count the unwind once per gang: only the first member's Unreserve actually
	// releases the matching attempt. Rejected siblings from an older attempt cannot
	// release or reject a newer retry because the token must still own the
	// assignment.
	released = g.assignments.Release(key, token, func() {
		if failedDomain {
			newFailedDomain = g.markFailedDomain(assignment.gang, placement.Domain{TopologyKey: assignment.topologyKey, Name: assignment.domain})
		}
		if g.handle != nil {
			g.handle.IterateOverWaitingPods(func(wp framework.WaitingPod) {
				if sameGang(wp.GetPod(), key) && g.attemptFor(wp.GetPod()) == token {
					wp.Reject(Name, "gang "+key+" unwound after a member failed to schedule")
				}
			})
		}
	})
	if released {
		gangUnwindTotal.Inc()
		assignedGroups.Set(float64(g.assignments.Len()))
		g.activateReservationBlocked(token)
	}
	g.forgetAttempt(pod, token)
	return released, newFailedDomain
}

func (g *GangPack) hasWaitingAttempt(key string, token uint64) bool {
	g.attemptMu.RLock()
	binding := g.bindingPods[token] > 0
	g.attemptMu.RUnlock()
	if !binding || g.handle == nil {
		return false
	}
	found := false
	g.handle.IterateOverWaitingPods(func(wp framework.WaitingPod) {
		if sameGang(wp.GetPod(), key) && g.attemptFor(wp.GetPod()) == token {
			found = true
		}
	})
	return found
}

// releaseStaleGang removes a name-keyed commitment when its PodGroup is absent.
// The immutable UID check in currentAssignment handles the corresponding
// recreate case.
func (g *GangPack) releaseStaleGang(key string) {
	if g.assignments == nil {
		return
	}
	_, token, _, found := g.assignments.GetOwned(key)
	if !found {
		return
	}
	g.releaseAttempt(&assignmentState{gang: gangInfo{key: key}, commitment: token}, nil, false)
	g.failedMu.Lock()
	for failedKey := range g.failedDomains {
		if strings.HasPrefix(failedKey, key+"\x00") {
			delete(g.failedDomains, failedKey)
		}
	}
	g.failedMu.Unlock()
}

func podAttemptKey(pod *v1.Pod) string {
	if pod == nil {
		return ""
	}
	if pod.UID != "" {
		return string(pod.UID)
	}
	if pod.Name != "" {
		return pod.Namespace + "/" + pod.Name
	}
	// Unit-test pods may omit API identity; the same object is retained by the
	// fake WaitingPod, so pointer identity is sufficient there.
	return fmt.Sprintf("%p", pod)
}

func (g *GangPack) rememberAttempt(pod *v1.Pod, token uint64) {
	key := podAttemptKey(pod)
	if key == "" {
		return
	}
	g.attemptMu.Lock()
	defer g.attemptMu.Unlock()
	if previous, ok := g.attemptByPod[key]; ok {
		if previous == token {
			return
		}
		g.removeBindingPod(previous)
	}
	if g.attemptByPod == nil {
		g.attemptByPod = make(map[string]uint64)
		g.bindingPods = make(map[uint64]int)
	}
	g.attemptByPod[key] = token
	g.bindingPods[token]++
}

func (g *GangPack) attemptFor(pod *v1.Pod) uint64 {
	key := podAttemptKey(pod)
	g.attemptMu.RLock()
	token := g.attemptByPod[key]
	g.attemptMu.RUnlock()
	return token
}

func (g *GangPack) forgetAttempt(pod *v1.Pod, token uint64) {
	key := podAttemptKey(pod)
	g.attemptMu.Lock()
	if current, ok := g.attemptByPod[key]; ok && current == token {
		delete(g.attemptByPod, key)
		g.removeBindingPod(token)
	}
	g.attemptMu.Unlock()
}

// The caller holds attemptMu while removing a pod from its binding attempt.
func (g *GangPack) removeBindingPod(token uint64) {
	if g.bindingPods[token] <= 1 {
		delete(g.bindingPods, token)
		return
	}
	g.bindingPods[token]--
}

func (g *GangPack) rememberReservationBlocked(pod *v1.Pod) {
	key := podAttemptKey(pod)
	if key == "" {
		return
	}
	g.blockedMu.Lock()
	if g.reservationBlocked == nil {
		g.reservationBlocked = make(map[string]*v1.Pod)
	}
	delete(g.waitingForNodes, key)
	g.reservationBlocked[key] = pod
	g.blockedMu.Unlock()
}

func (g *GangPack) forgetReservationBlocked(pod *v1.Pod) {
	g.blockedMu.Lock()
	key := podAttemptKey(pod)
	delete(g.reservationBlocked, key)
	delete(g.waitingForNodes, key)
	g.blockedMu.Unlock()
}

// A gang waiting for specific nodes retries once when one of their owners
// finishes or unwinds. Pods choosing among domains can retry on any release.
func (g *GangPack) activateReservationBlocked(id uint64) {
	if g.handle == nil {
		return
	}
	g.blockedMu.Lock()
	pods := g.reservationBlocked
	g.reservationBlocked = make(map[string]*v1.Pod)
	for key, wait := range g.waitingForNodes {
		ownRelease := wait.eviction != 0 && wait.eviction == id
		if !ownRelease && !slices.Contains(wait.ids, id) {
			continue
		}
		delete(g.waitingForNodes, key)
		// Both gangs can release at once. Only a gang that still holds its nodes needs this retry.
		if wait.eviction != 0 && !g.assignments.HoldsEviction(wait.eviction) {
			continue
		}
		if pods == nil {
			pods = make(map[string]*v1.Pod)
		}
		pods[key] = wait.pod
	}
	g.blockedMu.Unlock()
	if len(pods) > 0 {
		gangActivationTotal.WithLabelValues(activationTriggerReservationReleased).Inc()
		g.handle.Activate(klog.Background(), pods)
	}
}

// PostBind clears successful-cycle bookkeeping. Failed binding cycles take the
// Unreserve path instead.
func (g *GangPack) PostBind(_ context.Context, state framework.CycleState, pod *v1.Pod, _ string) {
	if assignment := readAssignment(state); assignment != nil {
		g.forgetAttempt(pod, assignment.commitment)
	}
	g.forgetReservationBlocked(pod)
}
