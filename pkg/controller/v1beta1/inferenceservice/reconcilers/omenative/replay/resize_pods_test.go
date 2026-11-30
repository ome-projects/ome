package replay

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func resizeWithWorkers(e resizeExample, workers int32) (instance.Scenario, string) {
	walk, s := e.workloadWalk(), e.serviceWalk()
	if workers == 0 {
		return walk, s
	}
	walk.Initial.Spec.Workers = workers
	walk.Initial.Spec.TopologyKey = "topology.example.com/domain"
	walk.Initial.Spec.SchedulerName = "gang-scheduler"
	walk.Initial.Spec.GangScheduling = true
	var pods []instance.PodSpec
	for _, p := range walk.Initial.Pods {
		p.Runner = types.RunnerLeader
		pods = append(pods, p)
		p.Runner, p.Routed = types.RunnerWorker, false
		for ordinal := range workers {
			p.Ordinal = ordinal
			pods = append(pods, p)
		}
	}
	walk.Initial.Pods = pods
	s = strings.Replace(s, "decoder: {replicas:", fmt.Sprintf("decoder: {workers: %d, replicas:", workers), 1)
	return walk, s
}

func TestResizeListsGangEndpointsAfterThePodsGetAddresses(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	_, s := resizeWithWorkers(e, 1)
	s += `  - tick: 3
  - tick: 4
    events: [{member.readyOnTarget: {component: decoder, index: 8, listedAfter: 1s}}]
  - tick: 5
    events: [{clock.advance: 1s}]
`
	type entries struct{ leaders, workers, ready int }
	// Both pods appear in the headless Service. The leader also appears in the routed Service.
	want := map[int]entries{4: {leaders: 2, workers: 1, ready: 2}, 5: {leaders: 2, workers: 1, ready: 3}}
	runGangTicks(t, s, func(d *driver, tick int) {
		leader := d.podName(e.component, podState{index: e.decode, role: types.RunnerLeader})
		worker := d.podName(e.component, podState{index: e.decode, role: types.RunnerWorker})
		list := &discoveryv1.EndpointSliceList{}
		if err := d.cluster.cli.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		var got entries
		for _, slice := range list.Items {
			for _, endpoint := range slice.Endpoints {
				if endpoint.TargetRef == nil {
					continue
				}
				switch endpoint.TargetRef.Name {
				case leader:
					got.leaders++
				case worker:
					got.workers++
				default:
					continue
				}
				if len(endpoint.Addresses) != 1 || endpoint.Addresses[0] == "" {
					t.Errorf("tick %d: %s has addresses %v", tick, endpoint.TargetRef.Name, endpoint.Addresses)
				}
				if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
					got.ready++
				}
			}
		}
		if got != want[tick] {
			t.Errorf("tick %d: endpoint entries %+v, want %+v", tick, got, want[tick])
		}
	})
}

func checkNewResizePods(t *testing.T, tick int, pods, native []*corev1.Pod) {
	t.Helper()
	if len(pods) != len(native) {
		t.Fatalf("tick %d: service has %d new pods, workload has %d", tick, len(pods), len(native))
	}
	for i, pod := range pods {
		if native[i].Spec.NodeName != "" || len(native[i].Status.ContainerStatuses) != 0 {
			t.Fatalf("workload pod %s was bound or started without a cluster event", native[i].Name)
		}
		if pod.Spec.NodeName != "" || pod.Status.PodIP != "" || len(pod.Status.ContainerStatuses) != 0 || pod.Status.Phase == corev1.PodRunning {
			t.Errorf("tick %d: %s has node %q, IP %q, phase %q and %d containers in status before startup", tick, pod.Name, pod.Spec.NodeName, pod.Status.PodIP, pod.Status.Phase, len(pod.Status.ContainerStatuses))
		}
	}
}

func TestResizeLeavesSchedulingAndStartupToTheCluster(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	for _, workers := range []int32{0, 1} {
		t.Run(fmt.Sprintf("%d-workers", workers), func(t *testing.T) {
			walk, s := resizeWithWorkers(e, workers)
			native := e.workloadViews(t, walk)[1].Pods[e.decode]
			views := recreateViews(t, s+"  - tick: 3\n  - tick: 4\n    events:\n      - member.readyOnTarget: {component: decoder, index: 8}\n")
			if len(native) != int(1+workers) {
				t.Fatalf("workload has %d pods for the new Instance", len(native))
			}
			podsAt := func(v TickView) []*corev1.Pod { return query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode] }
			for _, v := range views[1:3] {
				checkNewResizePods(t, v.Tick, podsAt(v), native)
			}
			old := podsAt(views[1])
			started := podsAt(views[3])
			if len(started) != len(old) {
				t.Fatalf("after readiness, the Instance has %d pods, want %d", len(started), len(old))
			}
			for i, pod := range started {
				if pod.UID != old[i].UID || !isReady(pod) || pod.Spec.NodeName == "" {
					t.Errorf("after readiness, %s has UID %s, node %q and Ready=%t", pod.Name, pod.UID, pod.Spec.NodeName, isReady(pod))
				}
			}
		})
	}
}

func TestResizeSinglePodEndpointUsesThePodsAddress(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	spec := e.serviceWalk() + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 8}
  - tick: 5
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	var address string
	for _, v := range recreateViews(t, spec)[2:] {
		p := query.BucketPodsByInstanceIdx(v.Pods[e.component])[8][0]
		if v.Tick == 3 {
			address = p.Status.PodIP
		}
		if address == "" || p.Status.PodIP != address {
			t.Fatalf("tick %d: pod %s has IP %q, first address %q", v.Tick, p.Name, p.Status.PodIP, address)
		}
		found := false
		for _, slice := range v.EndpointSlices {
			for _, ep := range slice.Endpoints {
				if ep.TargetRef == nil || ep.TargetRef.UID != p.UID || !ptr.Deref(ep.Conditions.Ready, false) {
					continue
				}
				found = true
				if p.Status.PodIP == "" || !slices.Equal(ep.Addresses, []string{p.Status.PodIP}) {
					t.Fatalf("tick %d: ready endpoint has %v, pod %s has IP %q", v.Tick, ep.Addresses, p.Name, p.Status.PodIP)
				}
			}
		}
		if found != (v.Tick != 4) {
			t.Fatalf("tick %d: %s ready endpoint=%t", v.Tick, p.Name, found)
		}
	}
}

func TestResizeStartupBindsAnExistingNode(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	s := e.serviceWalk() + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	runGangTicks(t, s, func(d *driver, tick int) {
		if tick != 3 {
			return
		}
		pod := &corev1.Pod{}
		name := d.podName(e.component, podState{index: e.decode, role: types.RunnerDefault})
		if err := d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
			t.Fatal(err)
		}
		if err := d.cluster.cli.Get(t.Context(), client.ObjectKey{Name: pod.Spec.NodeName}, &corev1.Node{}); err != nil {
			t.Fatalf("pod %s reports startup on node %q: %v", name, pod.Spec.NodeName, err)
		}
	})
}

func TestResizeIncludesReplacementsAdmittedWithNewSlots(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	for _, test := range []struct {
		name, third, fourth string
		release             bool
	}{
		{name: "release", release: true, fourth: "    events:\n      - member.held[released]: {component: engine}\n"},
		{name: "new image", third: "    events:\n      - spec.revision[new]: {component: engine, image: example.com/runner:v3}\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := e.serviceWalk() + "  - tick: 3\n" + test.third
			var want map[string]string
			runGangTicks(t, s, func(d *driver, tick int) {
				if tick == 3 {
					want = resizePassPods(t, d, e.component, test.release)
				}
			})
			view := lastTick(t, s+"  - tick: 4\n"+test.fourth)
			got := make(map[string]string)
			for _, p := range view.Pods[e.component] {
				got[p.Name] = p.Spec.Containers[0].Image
			}
			// Release admits the full surge budget: four replacements run
			// beside the twelve creates (10% of 36, rounded up).
			if len(want) != 40 || !maps.Equal(want, got) {
				t.Fatalf("the replica admitted %d pods %v, the service shows %d pods %v", len(want), want, len(got), got)
			}
			updates := 0
			for _, row := range recreateRows(t, view.Replicas[e.component]) {
				if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate {
					updates++
				}
			}
			if updates != 4 {
				t.Fatalf("expected four updates beside the twelve creates, got %d", updates)
			}
		})
	}
}

func resizeReplicaPass(t *testing.T, d *driver, component v1beta1.ComponentType, release bool) *replicaPass {
	t.Helper()
	ctx := t.Context()
	ir, err := d.replica(ctx, component)
	if err != nil {
		t.Fatal(err)
	}
	if release {
		if ir.Annotations == nil {
			ir.Annotations = map[string]string{}
		}
		ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = ir.Status.UpdateRevision
		if err := d.cluster.cli.Update(ctx, ir); err != nil {
			t.Fatal(err)
		}
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		t.Fatal(err)
	}
	return pass
}

func resizePassPods(t *testing.T, d *driver, component v1beta1.ComponentType, release bool) map[string]string {
	t.Helper()
	pass := resizeReplicaPass(t, d, component, release)
	ctx := t.Context()
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(component), false)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]string, len(pods))
	for _, p := range pods {
		result[p.Name] = p.Spec.Containers[0].Image
	}
	return result
}

func TestResizeUsesThePodTheReplicaCreated(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	for _, workers := range []int32{0, 1} {
		t.Run(fmt.Sprintf("%d-workers", workers), func(t *testing.T) {
			_, s := resizeWithWorkers(e, workers)
			d, pass := replicaBeforeResizeRead(t, s, e)
			all, err := query.ListOMENativePodsByName(t.Context(), pass.objects, d.opts.Namespace, d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(e.component), false)
			if err != nil {
				t.Fatal(err)
			}
			want := query.IndexPodsByName(query.BucketPodsByInstanceIdx(all)[e.decode])
			v := lastTick(t, s)
			got := query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode]
			if len(want) != int(1+workers) || len(got) != len(want) {
				t.Fatalf("replica has %d pods, service has %d for one leader and %d workers", len(want), len(got), workers)
			}
			for _, pod := range got {
				checkResizePodTemplate(t, pod, want[pod.Name])
			}
		})
	}
}

func checkResizePodTemplate(t *testing.T, pod, want *corev1.Pod) {
	t.Helper()
	if want == nil {
		t.Fatalf("the replica did not create pod %s", pod.Name)
	}
	env := map[string]string{}
	for _, v := range want.Spec.Containers[0].Env {
		env[v.Name] = v.Value
	}
	if env["OME_ENGINE_ENDPOINT"] == "" || env["OME_ENGINE_REVISION_ENDPOINT"] == "" {
		t.Fatalf("the replica created %s without its two prefill endpoints", want.Name)
	}
	if diff := cmp.Diff(want.Spec, pod.Spec); diff != "" {
		t.Errorf("%s pod spec differs (-replica +service)\n%s", pod.Name, diff)
	}
	if !maps.Equal(want.Labels, pod.Labels) || !maps.Equal(want.Annotations, pod.Annotations) {
		t.Errorf("%s expected labels %v and annotations %v, got %v and %v", pod.Name, want.Labels, want.Annotations, pod.Labels, pod.Annotations)
	}
}
