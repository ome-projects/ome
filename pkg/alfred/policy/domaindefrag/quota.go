package domaindefrag

import (
	"cmp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag/plan"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
)

// claims is the GPU quota that replacements need and Kueue does not hold for
// them yet.
type claims struct {
	// held is what is claimed of each quota, by the name a plan.Draw gives
	// it.
	held map[string]int64
	// unsized is set when a move in flight shows no pod to read its claim
	// from. While it is, no replacement that needs quota is asked for.
	unsized bool
}

func (c *claims) add(draws []plan.Draw) {
	for _, draw := range draws {
		c.held[draw.Quota] += draw.Cost
	}
}

// admits reports whether Kueue could admit a replacement of the unit beside
// what is claimed.
func (c *claims) admits(unit plan.Unit) bool {
	total := map[string]int64{}
	for _, draw := range unit.Draws {
		total[draw.Quota] += draw.Cost
	}
	for _, draw := range unit.Draws {
		if c.unsized || c.held[draw.Quota]+total[draw.Quota] > draw.Ceiling {
			return false
		}
	}
	return true
}

// quotaName names the quota that the Instances of a ClusterQueue compete for
// with a GPU resource: its cohort tree's, or its own when it is in none. What
// every queue of a cohort tree could admit counts what the tree could lend
// it, so claims add up per tree.
func quotaName(snap *snapshot.ClusterSnapshot, queue string, resource corev1.ResourceName) string {
	if cohort := snap.Kueue.ClusterQueues[queue].Cohort; cohort != "" {
		return "cohort/" + cohort + " " + string(resource)
	}
	return "queue/" + queue + " " + string(resource)
}

// draws returns what a replacement of the Instance draws on. A replacement runs
// beside its original until it serves, so it needs quota of its own; pods that
// hold no GPU or name no queue need none. ok is false for a pod whose queue is
// not active: it admits nothing.
func draws(snap *snapshot.ClusterSnapshot, inst *snapshot.Instance) ([]plan.Draw, bool) {
	type key struct {
		queue    string
		resource corev1.ResourceName
	}
	costs := map[key]int64{}
	for _, pod := range inst.Pods {
		if pod.GPUs == 0 || pod.KueueQueue == "" {
			continue
		}
		queue, active, _ := snap.Kueue.ClusterQueue(pod.Namespace, pod.KueueQueue)
		if !active {
			return nil, false
		}
		if node := snap.Nodes[pod.Node]; node != nil {
			costs[key{queue, corev1.ResourceName(node.GPUResource)}] += pod.GPUs
			continue
		}
		// Which GPU resource the pod asks for is not known: it may be any
		// that its queue has.
		for resource := range snap.Kueue.ClusterQueues[queue].GPUs {
			costs[key{queue, resource}] += pod.GPUs
		}
	}
	var out []plan.Draw
	for k, cost := range costs {
		out = append(out, plan.Draw{Quota: quotaName(snap, k.queue, k.resource), Cost: cost, Ceiling: snap.Kueue.GPUHeadroom(k.queue, k.resource)})
	}
	slices.SortFunc(out, func(a, b plan.Draw) int {
		return cmp.Or(strings.Compare(a.Quota, b.Quota), cmp.Compare(a.Ceiling, b.Ceiling), cmp.Compare(a.Cost, b.Cost))
	})
	return out, true
}

// pending returns the quota that replacements of moves in flight need and
// Kueue does not hold yet: those of moves whose replacement does not exist
// or is not admitted. A replacement needs what its Instance's pods hold or
// what its own pods ask for. Pods of either may be gone: read from fewer
// pods than the Instance asks for, the claim is scaled up to all of them,
// and read from none, it is unsized.
func pending(snap *snapshot.ClusterSnapshot) *claims {
	claimed := &claims{held: map[string]int64{}}
	for comp, m := range inFlight(snap) {
		source, surge := ends(comp, m)
		if surge != nil && surge.Admitted {
			continue
		}
		var sample *snapshot.Instance
		read, want := 0, 0
		for _, inst := range []*snapshot.Instance{source, surge} {
			if inst == nil {
				continue
			}
			want = max(want, int(inst.DesiredPods))
			if len(inst.Pods) > read {
				sample, read = inst, len(inst.Pods)
			}
		}
		if sample == nil {
			claimed.unsized = true
			continue
		}
		needs, _ := draws(snap, sample)
		for _, draw := range needs {
			if read < want {
				draw.Cost = (draw.Cost*int64(want) + int64(read) - 1) / int64(read)
			}
			claimed.held[draw.Quota] += draw.Cost
		}
	}
	return claimed
}
