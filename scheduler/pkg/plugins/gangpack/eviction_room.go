package gangpack

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/kube-scheduler/framework"

	"sigs.k8s.io/ome/scheduler/pkg/placement"
)

const evictionRoomWaitKey framework.StateKey = "gangpack.evictionRoomWait"

// A gang with too few private nodes can still fit when another gang releases a node.
// PostFilter checks those placements after the other plugins have read the pod.
type evictionRoomWait struct {
	assignment *assignmentState
	members    gangMembers
	need       int
	nodes      []domainNode
	claims     placement.NodeClaims
}

// These inputs belong to the same scheduling pass and are read-only after PreFilter.
func (w *evictionRoomWait) Clone() framework.StateData { return w }

func (g *GangPack) waitForRoomInDomain(state framework.CycleState, c *gangCycle, nodes []domainNode, claims placement.NodeClaims) *framework.Status {
	if !g.assignments.HoldsEviction(c.assignment.commitment) {
		return g.waitForUsableNodes(c, nodes, claims)
	}
	key := podAttemptKey(c.pod)
	delete(g.waitingForNodes, key)
	delete(g.reservationBlocked, key)
	state.Write(evictionRoomWaitKey, &evictionRoomWait{
		assignment: c.assignment, members: c.members, need: c.need, nodes: nodes, claims: claims,
	})
	return framework.NewStatus(framework.Unschedulable, "the gang needs a shared node. The scheduler will check whether the gang can use it")
}

func (g *GangPack) checkEvictionRoom(ctx context.Context, state framework.CycleState, w *evictionRoomWait, pod *v1.Pod) *framework.Status {
	candidates := candidateNodes(w.nodes, w.members, w.need)
	possible := g.possibleSharedNodes(ctx, state, pod, sets.List(candidates))
	names := w.neededClaims(possible)
	if len(names) == 0 {
		return nil
	}
	return g.waitForEvictionClaims(w.assignment, pod, names)
}

func (w *evictionRoomWait) neededClaims(possible []string) []string {
	needed := sets.New[string]()
	privateFits := false
	for _, name := range possible {
		if w.claims[name] != 0 {
			needed.Insert(name)
		} else {
			privateFits = true
		}
	}
	if privateFits {
		// This pod fits a private node only if a sibling can take one of the shared nodes.
		for class := range sets.New(w.members.classOf[1:]...) {
			needed.Insert(sharedNodesForMember(w.nodes, w.claims, w.members.classes[class])...)
		}
	}
	return sets.List(needed)
}
