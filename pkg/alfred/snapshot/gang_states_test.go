package snapshot

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// gangFixture is InferenceService prod/svc whose engine Instances are gangs
// of one leader and three workers, each pod taking a whole 4-GPU node. Nodes
// n0 to n7 are one pool.
func gangFixture(rows ...v1beta1.OMENativeInstanceStatus) *omeNativeFixture {
	f := newOMENativeFixture()
	f.ir.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 3}}
	f.ir.Status.InstanceStatuses = rows
	f.pods = nil
	for i := 0; i < 8; i++ {
		f.extra = append(f.extra, gpuNode(fmt.Sprintf("n%d", i), "4", nil))
	}
	return f
}

func creatingRow(index int32, incarnation int64) v1beta1.OMENativeInstanceStatus {
	row := readyOMERow(index, incarnation, 4)
	row.Phase, row.ServingPodCount, row.AvailablePodCount = v1beta1.OMENativeInstanceCreating, 0, 0
	return row
}

// gangPods are the four pods of one incarnation of an Instance. A pod with
// an empty node is pending and unschedulable since a minute ago.
func gangPods(f *omeNativeFixture, index int32, incarnation int64, nodes ...string) []*corev1.Pod {
	var pods []*corev1.Pod
	for i, node := range nodes {
		runner, ordinal := "worker", int32(i-1)
		if i == 0 {
			runner, ordinal = "leader", 0
		}
		pod := omeNativePod(f, index, incarnation, runner, ordinal, node)
		pod.Name = fmt.Sprintf("svc-engine-%d-%d-%s-%d", index, incarnation, runner, ordinal)
		pod.CreationTimestamp = metav1.NewTime(buildNow.Add(-time.Hour))
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}
		if node == "" {
			pod.Status.Phase = corev1.PodPending
			pod.Status.StartTime = nil
			pod.Status.Conditions = []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
				LastTransitionTime: metav1.NewTime(buildNow.Add(-time.Minute)),
			}}
		}
		pods = append(pods, pod)
	}
	return pods
}

func buildGangs(t *testing.T, f *omeNativeFixture, extra ...runtime.Object) *ClusterSnapshot {
	t.Helper()
	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).WithRuntimeObjects(append(f.runtimeObjects(), extra...)...).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func describe(gangs []WaitingGang) string {
	out := ""
	for _, g := range gangs {
		out += fmt.Sprintf("{%s pool=%q nodes=%d since=-%s} ", g.Key, g.GPUPool, g.Nodes, buildNow.Sub(g.Since))
	}
	return "[" + out + "]"
}

func TestBuildReadsTheGangsThatWaitFromPodStates(t *testing.T) {
	pending := []string{"", "", "", ""}
	const pool, none = testPool, ""
	for _, tc := range []struct {
		name string
		// want is the gang that should be read as waiting for room, as
		// "key pool nodes", or none.
		want  string
		build func() (*omeNativeFixture, []runtime.Object)
	}{
		{"baseline: four pending unschedulable pods", "prod/svc/engine/0 " + pool + " 4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			return f, nil
		}},
		{"a rebuild: two pods bound, two pending", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, "n0", "n1", "", "")
			return f, nil
		}},
		{"a rebuild: two pods bound, two pending, InferenceReplica status one generation behind", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, "n0", "n1", "", "")
			f.ir.Generation++
			return f, nil
		}},
		{"a rebuild: old incarnation terminating on its nodes, new incarnation pending", none, func() (*omeNativeFixture, []runtime.Object) {
			row := creatingRow(0, 2)
			row.Phase = v1beta1.OMENativeInstanceRestarting
			f := gangFixture(row)
			old := gangPods(f, 0, 1, "n0", "n1", "n2", "n3")
			now := metav1.NewTime(buildNow)
			for _, pod := range old {
				pod.DeletionTimestamp, pod.Finalizers = &now, []string{"example.com/hold"}
			}
			f.pods = append(old, gangPods(f, 0, 2, pending...)...)
			return f, nil
		}},
		{"held by an admission gate", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}
				pod.Status.Conditions[0].Reason = corev1.PodReasonSchedulingGated
			}
			return f, nil
		}},
		{"unschedulable with a nominated node (the scheduler preempts for it)", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for i, pod := range f.pods {
				pod.Status.NominatedNodeName = fmt.Sprintf("n%d", i)
			}
			return f, nil
		}},
		{"its InferenceService is being deleted", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			now := metav1.NewTime(buildNow)
			f.isvc.DeletionTimestamp, f.isvc.Finalizers = &now, []string{"example.com/hold"}
			return f, nil
		}},
		{"its Instance row is Deleting", none, func() (*omeNativeFixture, []runtime.Object) {
			row := creatingRow(0, 1)
			row.Phase = v1beta1.OMENativeInstanceDeleting
			f := gangFixture(row)
			f.pods = gangPods(f, 0, 1, pending...)
			return f, nil
		}},
		{"two of its four pending pods are being deleted", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			now := metav1.NewTime(buildNow)
			for _, pod := range f.pods[:2] {
				pod.DeletionTimestamp, pod.Finalizers = &now, []string{"kueue.x-k8s.io/managed"}
			}
			return f, nil
		}},
		{"a single-pod Instance", none, func() (*omeNativeFixture, []runtime.Object) {
			f := newOMENativeFixture()
			row := readyOMERow(3, 1, 1)
			row.Phase = v1beta1.OMENativeInstanceCreating
			f.ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
			pod := gangPods(f, 3, 1, "")[0]
			pod.Labels["ome.io/runner"] = "default"
			f.pods = []*corev1.Pod{pod}
			f.extra = append(f.extra, gpuNode("n0", "4", nil))
			return f, nil
		}},
		{"a single-pod Instance with both ordinals pending", none, func() (*omeNativeFixture, []runtime.Object) {
			f := newOMENativeFixture()
			row := readyOMERow(3, 1, 1)
			row.Phase = v1beta1.OMENativeInstanceCreating
			f.ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
			a, b := gangPods(f, 3, 1, "")[0], gangPods(f, 3, 1, "")[0]
			a.Labels["ome.io/runner"], b.Labels["ome.io/runner"] = "default", "default"
			b.Labels["ome.io/pod-ordinal"], b.Name = "1", "svc-engine-3-other"
			f.pods = []*corev1.Pod{a, b}
			f.extra = append(f.extra, gpuNode("n0", "4", nil))
			return f, nil
		}},
		{"its workload has a malformed migration request", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(readyOMERow(0, 1, 4), creatingRow(1, 1))
			f.pods = append(gangPods(f, 0, 1, "n0", "n1", "n2", "n3"), gangPods(f, 1, 1, pending...)...)
			f.isvc.Annotations = map[string]string{migrationAnnotationKey("by-hand"): `{"schemaVersion":"v1","component":"engine","instance":0}`}
			return f, nil
		}},
		{"its workload has a migration whose status row is invalid (the pending gang is the replacement)", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(readyOMERow(0, 1, 4), creatingRow(1, 1))
			f.pods = append(gangPods(f, 0, 1, "n0", "n1", "n2", "n3"), gangPods(f, 1, 1, pending...)...)
			f.isvc.Annotations = map[string]string{migrationAnnotationKey("u1"): `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"n0"}`}
			surge := int32(1)
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{
				RequestUUID: "u1", Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, SurgeInstance: &surge,
				Phase: "SomethingNew", StartedAt: metav1.NewTime(buildNow.Add(-time.Minute)),
			}}
			return f, nil
		}},
		{"pending pods of two incarnations of one index", none, func() (*omeNativeFixture, []runtime.Object) {
			row := creatingRow(0, 2)
			row.Phase = v1beta1.OMENativeInstanceRestarting
			f := gangFixture(row)
			f.pods = append(gangPods(f, 0, 1, pending...), gangPods(f, 0, 2, pending...)...)
			return f, nil
		}},
		{"two pools, pods select none (no pool attribution)", "prod/svc/engine/0  4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			other := gpuNode("other-0", "8", func(n *corev1.Node) { n.Labels["nvidia.com/gpu.product"] = "OTHER" })
			return f, []runtime.Object{other}
		}},
		{"two pools, pods pick theirs by required node affinity", "prod/svc/engine/0 " + pool + " 4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: "nvidia.com/gpu.product", Operator: corev1.NodeSelectorOpIn, Values: []string{testPool}},
					}}},
				}}}
			}
			other := gpuNode("other-0", "8", func(n *corev1.Node) { n.Labels["nvidia.com/gpu.product"] = "OTHER" })
			return f, []runtime.Object{other}
		}},
		{"two pools, pods pick theirs by node selector", "prod/svc/engine/0 " + pool + " 4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.Spec.NodeSelector = map[string]string{"nvidia.com/gpu.product": testPool}
			}
			other := gpuNode("other-0", "8", func(n *corev1.Node) { n.Labels["nvidia.com/gpu.product"] = "OTHER" })
			return f, []runtime.Object{other}
		}},
		{"pods of 2 GPUs on nodes of 4", "prod/svc/engine/0 " + pool + " 2", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}
			}
			return f, nil
		}},
		{"one node of 8 GPUs in a pool of 4-GPU nodes", "prod/svc/engine/0 " + pool + " 4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			return f, []runtime.Object{gpuNode("big-0", "8", nil)}
		}},
		{"held by a gate at creation an hour ago and refused since: it waits since its creation", "prod/svc/engine/0 " + pool + " 4", func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.Status.Conditions[0].LastTransitionTime = metav1.Time{}
			}
			return f, nil
		}},
		{"created one second ago and refused at once: the condition has no transition time", none, func() (*omeNativeFixture, []runtime.Object) {
			f := gangFixture(creatingRow(0, 1))
			f.pods = gangPods(f, 0, 1, pending...)
			for _, pod := range f.pods {
				pod.CreationTimestamp = metav1.NewTime(buildNow.Add(-time.Second))
				pod.Status.Conditions[0].LastTransitionTime = metav1.Time{}
			}
			return f, nil
		}},
	} {
		f, extra := tc.build()
		snap := buildGangs(t, f, extra...)
		got := none
		for _, g := range snap.WaitingGangs {
			got += fmt.Sprintf("%s %s %d", g.Key, g.GPUPool, g.Nodes)
		}
		if got != tc.want {
			t.Errorf("%s:\n\twaiting gangs = %s\n\twant %q", tc.name, describe(snap.WaitingGangs), tc.want)
		}
	}
}
