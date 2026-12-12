package replay_test

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Both components use the same twelve whole nodes. Each snapshot follows the controller writes of that tick.
func TestRebuiltGangsOfTwoAndFourFitTogether(t *testing.T) {
	views := map[int][]replay.TickView{}
	small, large := domainWalk(t, "two"), domainWalk(t, "four")
	err := replay.RunGangPlacements(t.Context(), small, large, func(view replay.TickView) {
		views[view.Tick] = append(views[view.Tick], view)
	})
	if err != nil {
		t.Fatal(err)
	}
	old := occupiedGangNodes(t, views[5])
	if len(old) != 12 {
		t.Fatalf("before rollout %d of 12 nodes are occupied", len(old))
	}
	leaving := occupiedGangNodes(t, views[8])
	free := freeGangNodes(leaving)
	if !reflect.DeepEqual(free, []string{"a-0", "a-1", "c-0", "c-1"}) {
		t.Fatalf("nodes free when the smaller gang seeks placement = %v", free)
	}
	afterRefusal := occupiedGangNodes(t, views[9])
	if got := freeGangNodes(afterRefusal); !reflect.DeepEqual(got, []string{"a-0", "a-1", "a-2", "a-3", "c-0", "c-1"}) {
		t.Fatalf("nodes free after the larger gang leaves = %v", got)
	}
	requireBothGangDomains(t, views[10])
	requirePairedServingBudget(t, views)
	final := occupiedGangNodes(t, views[14])
	if !reflect.DeepEqual(old, final) {
		t.Fatalf("placement before rollout %v, after %v", old, final)
	}
	for _, side := range views[14] {
		pods := side.Pods[1]
		if !query.PodSetReadyAndServing(pods, int32(len(pods))) || len(side.Routed) != 2 {
			t.Errorf("expected both leaders routed and every rebuilt member serving, got %v", side.Routed)
		}
		for _, pod := range pods {
			if build, _ := query.InstanceIncarnationFromLabels(pod); build != 2 {
				t.Errorf("pod %s remained on build %d", pod.Name, build)
			}
		}
	}
}

func domainWalk(t *testing.T, width string) *replay.Scenario {
	t.Helper()
	return placementWalk(t, "gang-of-"+width+"-rebuilt-in-its-domain")
}

func placementWalk(t *testing.T, name string) *replay.Scenario {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("scenarios", name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse(data, vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	return scenario
}

func requireBothGangDomains(t *testing.T, views []replay.TickView) {
	t.Helper()
	if len(views) != 2 {
		t.Fatalf("received %d of the two components", len(views))
	}
	for i, expected := range []struct {
		width  int
		domain string
	}{{2, "c"}, {4, "a"}} {
		pods := views[i].Pods[1]
		if len(pods) != expected.width {
			t.Fatalf("found %d of %d replacement members", len(pods), expected.width)
		}
		for _, pod := range pods {
			if pod.Spec.NodeName != "" {
				t.Fatalf("%s already has node %s before placement", pod.Name, pod.Spec.NodeName)
			}
			requireGangDomain(t, pod, expected.domain)
		}
	}
}

func requirePairedServingBudget(t *testing.T, views map[int][]replay.TickView) {
	t.Helper()
	for tick := 5; tick <= 14; tick++ {
		sides := views[tick]
		if len(sides) != 2 {
			t.Fatalf("tick %d has %d of the two components", tick, len(sides))
		}
		requireGangCounts(t, sides[0], 2)
		requireGangCounts(t, sides[1], 4)
	}
}

func requireGangCounts(t *testing.T, side replay.TickView, width int) {
	t.Helper()
	pods, serving := 0, 0
	for _, gang := range side.Pods {
		pods += len(gang)
		if gangServes(gang, width, side.Routed) {
			serving++
		}
	}
	if serving < 1 || len(side.Routed) > 2 || pods > 2*width {
		t.Fatalf("at tick %d, gangs of %d have %d serving gangs, %d routed pods and %d pods in total",
			side.Tick, width, serving, len(side.Routed), pods)
	}
}

func gangServes(pods []*corev1.Pod, width int, routed map[string]string) bool {
	if len(pods) != width || !query.PodSetReadyAndServing(pods, int32(width)) {
		return false
	}
	revision := query.RevisionFromPod(pods[0])
	routedLeader := false
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodRunning || pod.Spec.NodeName == "" || !revision.Same(query.RevisionFromPod(pod)) {
			return false
		}
		if pod.Labels[query.LabelRunner] == types.RunnerLeader && routed[pod.Name] != "" {
			routedLeader = true
		}
	}
	return routedLeader
}

func TestUnrestrictedRebuildLeavesTwoFreeNodesInEachDomain(t *testing.T) {
	small, large := domainWalk(t, "two"), domainWalk(t, "four")
	small.Initial.Config.GangDomainFullGrace = ""
	for i := range small.Timeline[8].Events {
		small.Timeline[8].Events[i].Args.ExpectAffinityRefusal = false
	}
	// The smaller gang already occupies its new nodes when the larger gang seeks a placement.
	small.Timeline[10].Events = slices.DeleteFunc(small.Timeline[10].Events, func(e replay.TimelineEvent) bool { return e.ID == "gang.place" })
	var views []replay.TickView
	err := replay.RunGangPlacements(t.Context(), small, large, func(view replay.TickView) {
		if view.Tick == 9 {
			views = append(views, view)
		}
	})
	if err == nil || !strings.Contains(err.Error(), "decoder tick 11") || !strings.Contains(err.Error(), "cannot take node \"a-0\"") {
		t.Fatalf("expected the larger gang to find its node occupied: %v", err)
	}
	if free := freeGangNodes(occupiedGangNodes(t, views)); !reflect.DeepEqual(free, []string{"a-2", "a-3", "c-0", "c-1"}) {
		t.Fatalf("the two free pairs of nodes should strand the gang of four: %v", free)
	}
}

func occupiedGangNodes(t *testing.T, views []replay.TickView) map[string]string {
	t.Helper()
	if len(views) != 2 || !views[0].Now.Equal(views[1].Now) {
		t.Fatal("both components must report the same instant")
	}
	occupied := map[string]string{}
	for _, view := range views {
		for _, gang := range view.Pods {
			for _, pod := range gang {
				name := pod.Spec.NodeName
				if name == "" {
					continue
				}
				if previous := occupied[name]; previous != "" {
					t.Fatalf("%s and %s both occupy node %s", previous, pod.Name, name)
				}
				occupied[name] = pod.Name
			}
		}
	}
	return occupied
}

func freeGangNodes(occupied map[string]string) []string {
	var free []string
	for _, domain := range []string{"a", "b", "c"} {
		for i := 0; i < 4; i++ {
			if name := fmt.Sprintf("%s-%d", domain, i); occupied[name] == "" {
				free = append(free, name)
			}
		}
	}
	return free
}

func TestDomainReleaseLetsTheNextAttemptChooseItsOwnPlacement(t *testing.T) {
	observeWalk(t, "rebuilt-gang-waits-one-minute-then-changes-domain", func(view replay.TickView) {
		if len(view.RetryBlocks) != 0 {
			t.Fatalf("tick %d charged the revision for a placement wait", view.Tick)
		}
		switch view.Tick {
		case 10:
			if view.Rows[0].Operation == nil || view.Rows[0].Operation.Waiting != types.WaitingReasonUnschedulable {
				t.Fatal("the attempt must still wait at exactly 60 seconds")
			}
		case 11:
			row := view.Rows[0]
			if row.Phase != types.InstancePhaseFailed || row.LastFailure == nil || row.LastFailure.Reason != types.WaitingReasonUnschedulable || row.Operation != nil {
				t.Fatalf("at 61 seconds the attempt should end as unschedulable: %+v", row)
			}
		case 8, 13, 20:
			want := map[int]string{8: "a", 13: "", 20: "b"}[view.Tick]
			if got := len(view.Pods[0]); got != 2 {
				t.Fatalf("tick %d has %d of 2 replacement pods", view.Tick, got)
			}
			for _, pod := range view.Pods[0] {
				requireGangDomain(t, pod, want)
			}
		}
	})
}

func requireGangDomain(t *testing.T, pod *corev1.Pod, value string) {
	t.Helper()
	var got []corev1.NodeSelectorTerm
	if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		got = a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	}
	var want []corev1.NodeSelectorTerm
	if value != "" {
		want = []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: "example.com/domain", Operator: corev1.NodeSelectorOpIn, Values: []string{value}},
		}}}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s required node terms = %v, want %v", pod.Name, got, want)
	}
}

func TestSurgeGangCanUseAnotherDomainWhileItsSourceServes(t *testing.T) {
	scenario := domainWalk(t, "two")
	scenario.Initial.Spec.Strategy, scenario.Initial.Spec.MaxSurge = "SurgeThenDrain", "1"
	scenario.Timeline = scenario.Timeline[:7]
	// After the start is admitted, the next pass creates the surge pods while the old leader still receives traffic.
	scenario.Timeline[6] = replay.Tick{Tick: 7}
	var last replay.TickView
	trace, err := replay.Run(t.Context(), scenario, replay.Options{Observer: func(v replay.TickView) { last = v }})
	if err != nil {
		t.Fatal(err)
	}
	if len(last.Pods[2]) != 2 || len(last.Pods[1]) != 2 || len(last.Routed) != 2 {
		t.Fatalf("expected two surge pods beside both serving sources:\n%s", trace)
	}
	for _, pod := range last.Pods[2] {
		requireGangDomain(t, pod, "")
		if pod.Spec.NodeName != "" {
			t.Errorf("surge pod was already bound to %s", pod.Spec.NodeName)
		}
	}
}

func TestWaitingGangHasTooFewNodesInItsRequiredDomain(t *testing.T) {
	scenario := placementWalk(t, "rebuilt-gang-waits-one-minute-then-changes-domain")
	scenario.Timeline = scenario.Timeline[:9]
	refusal := &scenario.Timeline[8]
	refusal.Events = refusal.Events[:2]
	refusal.Events[1].Args.Nodes = []string{"a-0", "a-1"}
	refusal.Events[1].Args.ExpectAffinityRefusal = false
	_, err := replay.Run(t.Context(), scenario, replay.Options{})
	if err == nil || !strings.Contains(err.Error(), "node a-1 cannot take pod") || !strings.Contains(err.Error(), "cordoned=true") {
		t.Fatalf("the scheduler should find only one usable node in domain a: %v", err)
	}
}
