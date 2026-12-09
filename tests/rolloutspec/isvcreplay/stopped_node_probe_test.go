package isvcreplay_test

import (
	"context"
	"fmt"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
)

// stoppedNodeServiceWalk is one whole-service walk in which a node stops
// reporting, with the Instances of each member that have a pod on that
// node. A member the row does not name keeps every pod.
type stoppedNodeServiceWalk struct {
	name  string
	taken map[v1beta1.ComponentType]int32
}

// stoppedNodeServiceWalks are the walks the probe reads. A family's rows
// file appends them.
var stoppedNodeServiceWalks []stoppedNodeServiceWalk

// TestStoppedNodeServiceWalksLoseWhatTheNodeTakes replays each walk and
// counts every member's serving pods on every tick. The members the row
// names stop serving in one and the same tick, each by the number the row
// says and at once. From then on no member serves fewer pods than its
// count less what the node took, and the fewest it serves is exactly that
// number. A member the row does not name serves its whole count on every
// tick. The lane's stand-in is one pod per Instance, so a pod is an
// Instance here.
//
// The test guards the walk, not the engine. The pods of a service walk
// are stand-ins that the walk's own events move, and each member's desired
// count is the only engine output read here. So the test holds a walk to
// its row and holds no reading of the engine.
func TestStoppedNodeServiceWalksLoseWhatTheNodeTakes(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, walk := range stoppedNodeServiceWalks {
		tc, ok := byName[walk.name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.name)
		}
		t.Run(walk.name, func(t *testing.T) {
			parallelRow(t)
			reader := &stoppedNodeServiceReader{want: walk, members: map[v1beta1.ComponentType]*stoppedNodeMember{}}
			observe := func(view replay.TickView) {
				for _, finding := range reader.read(view) {
					t.Error(finding)
				}
			}
			if trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
			}
			for _, finding := range reader.end() {
				t.Error(finding)
			}
		})
	}
}

// stoppedNodeMember is one member's serving count over a walk: the count
// its spec asks for, whether it ever served that count, the tick it first
// fell short on with the pods serving then, and the fewest it served.
type stoppedNodeMember struct {
	desired  int32
	stood    bool
	lossTick int
	atLoss   int32
	fewest   int32
}

// stoppedNodeServiceReader reads one walk's ticks.
type stoppedNodeServiceReader struct {
	want    stoppedNodeServiceWalk
	members map[v1beta1.ComponentType]*stoppedNodeMember
}

// read is the reading of one tick, returned as the sentences the probe
// fails with.
func (r *stoppedNodeServiceReader) read(view replay.TickView) []string {
	var findings []string
	for _, c := range v1beta1.RoleTypes() {
		ir := view.Replicas[c]
		if ir == nil || ir.Spec.Replicas == nil {
			continue
		}
		m := r.members[c]
		if m == nil {
			m = &stoppedNodeMember{fewest: -1}
			r.members[c] = m
		}
		m.desired = *ir.Spec.Replicas
		var serving int32
		for _, pod := range view.Pods[c] {
			if podreadiness.ReadyAndServing(pod) {
				serving++
			}
		}
		if serving >= m.desired && m.desired > 0 {
			m.stood = true
		}
		if !m.stood {
			continue
		}
		if serving < m.desired && m.lossTick == 0 {
			m.lossTick, m.atLoss = view.Tick, serving
		}
		if m.fewest < 0 || serving < m.fewest {
			m.fewest = serving
		}
		if left := m.desired - r.want.taken[c]; serving < left {
			findings = append(findings, fmt.Sprintf("tick %d: %d %s pod(s) serve; the node took %d of %d, so %d must serve", view.Tick, serving, c, r.want.taken[c], m.desired, left))
		}
	}
	return findings
}

// end holds the walk as a whole to its row.
func (r *stoppedNodeServiceReader) end() []string {
	var findings []string
	lossTick := 0
	for _, c := range v1beta1.RoleTypes() {
		m, taken := r.members[c], r.want.taken[c]
		switch {
		case m == nil && taken > 0:
			findings = append(findings, fmt.Sprintf("the row names %s and the service has no such member", c))
		case m == nil:
		case !m.stood:
			findings = append(findings, fmt.Sprintf("no tick shows every %s Instance serving, so the walk proves no serving minimum for it", c))
		default:
			findings = append(findings, m.rowFindings(c, taken, &lossTick)...)
		}
	}
	return findings
}

// rowFindings holds one member that served its count to the row: the
// fewest it served, the drop at once, and the tick the other members
// dropped on.
func (m *stoppedNodeMember) rowFindings(c v1beta1.ComponentType, taken int32, lossTick *int) []string {
	var findings []string
	left := m.desired - taken
	if m.fewest != left {
		findings = append(findings, fmt.Sprintf("the fewest %s pods serving is %d; the node took %d of %d, so it is %d when the walk loses what the node takes and nothing else", c, m.fewest, taken, m.desired, left))
	}
	if taken == 0 || m.lossTick == 0 {
		return findings
	}
	if m.atLoss != left {
		findings = append(findings, fmt.Sprintf("%s falls to %d of %d on tick %d and lower later; a stopped node takes its pods in one tick", c, m.atLoss, m.desired, m.lossTick))
	}
	if *lossTick == 0 {
		*lossTick = m.lossTick
	} else if m.lossTick != *lossTick {
		findings = append(findings, fmt.Sprintf("%s stops serving on tick %d and another member on tick %d; a stopped node takes its pods in one tick", c, m.lossTick, *lossTick))
	}
	return findings
}
