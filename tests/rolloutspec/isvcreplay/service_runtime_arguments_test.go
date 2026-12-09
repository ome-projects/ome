package isvcreplay_test

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type runtimePodStart struct {
	created, probed int
	bound           time.Time
	served          bool
}

func TestRuntimeArgumentsReachAllSixReplacements(t *testing.T) {
	tc := scenarioNamed(t, runtimeArgumentsWalk)
	old := map[types.UID]bool{}
	newPods := map[types.UID]*runtimePodStart{}
	_, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: func(v replay.TickView) {
		if v.Service.Generation != 1 {
			t.Fatalf("tick %d service generation = %d", v.Tick, v.Service.Generation)
		}
		for c, pods := range v.Pods {
			for _, p := range pods {
				if v.Tick == 1 {
					old[p.UID] = true
				}
				checkRuntimePod(t, v, c, p, old[p.UID], newPods)
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(old) != 6 || len(newPods) != 6 {
		t.Fatalf("saw %d original UIDs and %d replacement UIDs, want six of each", len(old), len(newPods))
	}
	for uid, pod := range newPods {
		if !pod.served {
			t.Errorf("replacement %s never served", uid)
		}
	}
}

func checkRuntimePod(t *testing.T, v replay.TickView, c v1beta1.ComponentType, p *corev1.Pod, old bool, starts map[types.UID]*runtimePodStart) {
	t.Helper()
	runner := p.Spec.Containers[0]
	if p.UID == "" || runner.Image != "registry.example.com/runtime:v1" || !slices.Contains(runner.Env, corev1.EnvVar{Name: "TEST_REV", Value: "v1"}) {
		t.Fatalf("tick %d %s lost its identity, image or original environment", v.Tick, p.Name)
	}
	if podreadiness.IsPodReady(p) && p.Spec.NodeName == "" {
		t.Fatalf("tick %d %s is Ready without a node", v.Tick, p.Name)
	}
	if old {
		if len(runner.Args) != 0 {
			t.Fatalf("tick %d original %s has arguments %v", v.Tick, p.Name, runner.Args)
		}
		return
	}
	if !slices.Equal(runner.Args, []string{"--rev=v2"}) {
		t.Fatalf("tick %d replacement %s has arguments %v", v.Tick, p.Name, runner.Args)
	}
	start := starts[p.UID]
	if start == nil {
		if p.Spec.NodeName != "" || p.Status.Phase != corev1.PodPending || len(p.Status.ContainerStatuses) != 0 {
			t.Fatalf("tick %d %s already has a node or a container at creation", v.Tick, p.Name)
		}
		start = &runtimePodStart{created: v.Tick}
		starts[p.UID] = start
	}
	checkRuntimeStartup(t, start, v, c, p)
}

func checkRuntimeStartup(t *testing.T, start *runtimePodStart, v replay.TickView, c v1beta1.ComponentType, p *corev1.Pod) {
	t.Helper()
	if p.Spec.NodeName == "" {
		return
	}
	wantNode := map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "node-a", v1beta1.DecoderComponent: "node-b"}[c]
	if p.Spec.NodeName != wantNode {
		t.Fatalf("tick %d %s is bound to %s, want %s", v.Tick, p.Name, p.Spec.NodeName, wantNode)
	}
	if start.bound.IsZero() {
		if v.Tick <= start.created || len(p.Status.ContainerStatuses) != 1 || p.Status.ContainerStatuses[0].State.Waiting == nil {
			t.Fatalf("tick %d %s should first report a waiting container after scheduling", v.Tick, p.Name)
		}
		start.bound = v.Now
	}
	runner := p.Spec.Containers[0]
	if !slices.Contains(runner.Env, corev1.EnvVar{Name: "TEST_STARTUP_DELAY", Value: "15"}) {
		t.Fatalf("%s does not declare the 15-second startup delay", p.Name)
	}
	if start.probed == 0 && len(p.Status.ContainerStatuses) == 1 && p.Status.ContainerStatuses[0].Ready {
		if v.Now.Sub(start.bound) < 15*time.Second {
			t.Fatalf("tick %d %s passed its probe %s after binding", v.Tick, p.Name, v.Now.Sub(start.bound))
		}
		start.probed = v.Tick
	}
	if podreadiness.IsPodReady(p) {
		if start.probed == 0 || v.Tick <= start.probed {
			t.Fatalf("tick %d %s reported Ready before a separate successful probe", v.Tick, p.Name)
		}
		start.served = start.served || podreadiness.ReadyAndServing(p)
	}
}

func TestRuntimeRebuildWaitsForTheReplica(t *testing.T) {
	for _, field := range []string{"args", "image"} {
		t.Run(field, func(t *testing.T) {
			s := copyRuntimeWalk(t)
			if field == "image" {
				s.Initial.Service.Runtime.Env = nil
				step, at := runtimeEventOnTick(t, s, 2, "replica.targetBumped[runtime]", "")
				edit := &step.Events[at].Args
				edit.RunnerArgs, edit.Image = nil, "registry.example.com/runtime:v2"
			}
			if _, err := replay.Run(context.Background(), s, replay.Options{}); err != nil {
				t.Fatalf("serial rebuilds: %v", err)
			}
			// Move the second prefill start beside the first while only one pod may be unavailable.
			first, _ := runtimeEventOnTick(t, s, 4, replay.RecreateStarted, "engine")
			second, at := runtimeEventOnTick(t, s, 11, replay.RecreateStarted, "engine")
			first.Events = append(first.Events, second.Events[at])
			second.Events = slices.Delete(second.Events, at, at+1)
			_, err := replay.Run(context.Background(), s, replay.Options{})
			if err == nil || !strings.Contains(err.Error(), "did not admit Drain for engine Instance 1") {
				t.Fatalf("second rebuild returned %v, want the replica to refuse its start", err)
			}
		})
	}
}

func runtimeEventOnTick(t *testing.T, s *replay.Scenario, tick int, key, component string) (*replay.Tick, int) {
	t.Helper()
	for i := range s.Timeline {
		step := &s.Timeline[i]
		if step.Tick != tick {
			continue
		}
		for j, ev := range step.Events {
			if ev.Key() == key && ev.Args.Component == component {
				return step, j
			}
		}
	}
	t.Fatalf("tick %d has no %s event for %q", tick, key, component)
	return nil, 0
}

func copyRuntimeWalk(t *testing.T) *replay.Scenario {
	t.Helper()
	tc := scenarioNamed(t, runtimeArgumentsWalk)
	data, err := os.ReadFile(tc.path)
	if err != nil {
		t.Fatal(err)
	}
	s, err := replay.Parse(data, replay.Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRuntimeEndpointsFollowTheReadyPod(t *testing.T) {
	s := copyRuntimeWalk(t)
	for i := range s.Timeline {
		for j := range s.Timeline[i].Events {
			event := &s.Timeline[i].Events[j]
			if event.ID == "member.readyOnTarget" {
				event.Args.ListedAfter = "5s"
			}
		}
	}
	first := map[types.UID]time.Time{}
	listed := map[types.UID]bool{}
	_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(v replay.TickView) {
		checkRuntimeEndpoints(t, v, first, listed)
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 6 {
		t.Fatalf("observed %d replacement endpoints, want six", len(listed))
	}
	for uid, ready := range listed {
		if !ready {
			t.Errorf("replacement %s never gained a routed endpoint", uid)
		}
	}
}

func checkRuntimeEndpoints(t *testing.T, v replay.TickView, first map[types.UID]time.Time, listed map[types.UID]bool) {
	t.Helper()
	for c, pods := range v.Pods {
		for _, pod := range pods {
			if len(pod.Spec.Containers[0].Args) == 0 || !podreadiness.IsPodReady(pod) {
				continue
			}
			if first[pod.UID].IsZero() {
				first[pod.UID] = v.Now
			}
			name := query.PerRevisionServiceName(v.Service.Name, workload.ComponentType(c), pod.Labels[query.LabelRevisionHash])
			got := runtimeEndpointFor(v, name, pod.UID)
			want := v.Now.Sub(first[pod.UID]) >= 5*time.Second
			if got != want {
				t.Fatalf("tick %d service %s lists %s = %t, want %t", v.Tick, name, pod.Name, got, want)
			}
			listed[pod.UID] = got
		}
	}
}

func runtimeEndpointFor(v replay.TickView, service string, uid types.UID) bool {
	for _, slice := range v.EndpointSlices {
		if slice.Labels[discoveryv1.LabelServiceName] != service {
			continue
		}
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.UID == uid && ep.Conditions.Ready != nil && *ep.Conditions.Ready {
				return true
			}
		}
	}
	return false
}
