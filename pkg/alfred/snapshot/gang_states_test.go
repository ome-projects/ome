package snapshot

import (
	"fmt"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{nvidiaGPU: resource.MustParse("4")}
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

func waitingGangFixture(gpus string) *omeNativeFixture {
	f := gangFixture(creatingRow(0, 1))
	f.pods = gangPods(f, 0, 1, "", "", "", "")
	for _, p := range f.pods {
		p.Spec.Containers[0].Resources.Limits[nvidiaGPU] = resource.MustParse(gpus)
	}
	return f
}

type gangSummary struct {
	key, pool string
	nodes     int
	age       time.Duration
}

func TestBuildReadsTheGangsThatWaitFromPodStates(t *testing.T) {
	pending := []string{"", "", "", ""}
	baseline := []gangSummary{{"prod/svc/engine/0", testPool, 4, time.Minute}}
	otherPoolNode := func() *corev1.Node {
		return gpuNode("other-0", "8", func(n *corev1.Node) { n.Labels["nvidia.com/gpu.product"] = "OTHER" })
	}
	for _, tc := range []struct {
		name  string
		want  []gangSummary
		edit  func(*omeNativeFixture)
		build func() *omeNativeFixture
		check func(*testing.T, *ClusterSnapshot)
	}{
		{
			name: "baseline: four pending unschedulable pods",
			want: baseline,
			check: func(t *testing.T, snap *ClusterSnapshot) {
				t.Helper()
				g := snap.WaitingGangs[0]
				if g.Workload != (types.NamespacedName{Namespace: "prod", Name: "svc"}) ||
					g.Component != v1beta1.EngineComponent || g.Instance != 0 {
					t.Errorf("gang identity = %+v, want engine Instance 0 of prod/svc", g)
				}
			},
		},
		{
			name: "a rebuild: two pods bound, two pending",
			edit: func(f *omeNativeFixture) {
				f.pods = gangPods(f, 0, 1, "n0", "n1", "", "")
			},
		},
		{
			name: "a rebuild: two pods bound, two pending, InferenceReplica status one generation behind",
			edit: func(f *omeNativeFixture) {
				f.pods = gangPods(f, 0, 1, "n0", "n1", "", "")
				f.ir.Generation++
			},
		},
		{
			name: "a rebuild: old incarnation terminating on its nodes, new incarnation pending",
			build: func() *omeNativeFixture {
				row := creatingRow(0, 2)
				row.Phase = v1beta1.OMENativeInstanceRestarting
				f := gangFixture(row)
				old := gangPods(f, 0, 1, "n0", "n1", "n2", "n3")
				now := metav1.NewTime(buildNow)
				for _, pod := range old {
					pod.DeletionTimestamp, pod.Finalizers = &now, []string{"example.com/hold"}
				}
				f.pods = append(old, gangPods(f, 0, 2, pending...)...)
				return f
			},
		},
		{
			name: "held by an admission gate",
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}
					pod.Status.Conditions[0].Reason = corev1.PodReasonSchedulingGated
				}
			},
		},
		{
			name: "unschedulable with a nominated node (the scheduler preempts for it)",
			edit: func(f *omeNativeFixture) {
				for i, pod := range f.pods {
					pod.Status.NominatedNodeName = fmt.Sprintf("n%d", i)
				}
			},
		},
		{
			name: "its InferenceService is being deleted",
			edit: func(f *omeNativeFixture) {
				now := metav1.NewTime(buildNow)
				f.isvc.DeletionTimestamp, f.isvc.Finalizers = &now, []string{"example.com/hold"}
			},
		},
		{
			name: "its Instance row is Deleting",
			edit: func(f *omeNativeFixture) {
				f.ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceDeleting
			},
		},
		{
			name: "two of its four pending pods are being deleted",
			edit: func(f *omeNativeFixture) {
				now := metav1.NewTime(buildNow)
				for _, pod := range f.pods[:2] {
					pod.DeletionTimestamp, pod.Finalizers = &now, []string{"kueue.x-k8s.io/managed"}
				}
			},
		},
		{
			name: "a single-pod Instance",
			build: func() *omeNativeFixture {
				f := newOMENativeFixture()
				row := readyOMERow(3, 1, 1)
				row.Phase = v1beta1.OMENativeInstanceCreating
				f.ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
				pod := gangPods(f, 3, 1, "")[0]
				pod.Labels["ome.io/runner"] = "default"
				f.pods = []*corev1.Pod{pod}
				f.extra = append(f.extra, gpuNode("n0", "4", nil))
				return f
			},
		},
		{
			name: "a single-pod Instance with both ordinals pending",
			build: func() *omeNativeFixture {
				f := newOMENativeFixture()
				row := readyOMERow(3, 1, 1)
				row.Phase = v1beta1.OMENativeInstanceCreating
				f.ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
				a, b := gangPods(f, 3, 1, "")[0], gangPods(f, 3, 1, "")[0]
				a.Labels["ome.io/runner"], b.Labels["ome.io/runner"] = "default", "default"
				b.Labels["ome.io/pod-ordinal"], b.Name = "1", "svc-engine-3-other"
				f.pods = []*corev1.Pod{a, b}
				f.extra = append(f.extra, gpuNode("n0", "4", nil))
				return f
			},
		},
		{
			name: "its workload has a malformed migration request",
			build: func() *omeNativeFixture {
				f := gangFixture(readyOMERow(0, 1, 4), creatingRow(1, 1))
				f.pods = append(gangPods(f, 0, 1, "n0", "n1", "n2", "n3"), gangPods(f, 1, 1, pending...)...)
				f.isvc.Annotations = map[string]string{migrationAnnotationKey("by-hand"): `{"schemaVersion":"v1","component":"engine","instance":0}`}
				return f
			},
		},
		{
			name: "its workload has a migration whose status row is invalid (the pending gang is the replacement)",
			build: func() *omeNativeFixture {
				f := gangFixture(readyOMERow(0, 1, 4), creatingRow(1, 1))
				f.pods = append(gangPods(f, 0, 1, "n0", "n1", "n2", "n3"), gangPods(f, 1, 1, pending...)...)
				f.isvc.Annotations = map[string]string{migrationAnnotationKey("u1"): `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"n0"}`}
				surge := int32(1)
				f.ir.Status.Migrations = []v1beta1.MigrationStatus{{
					RequestUUID: "u1", Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, SurgeInstance: &surge,
					Phase: "SomethingNew", StartedAt: metav1.NewTime(buildNow.Add(-time.Minute)),
				}}
				return f
			},
		},
		{
			name: "pending pods of two incarnations of one index",
			build: func() *omeNativeFixture {
				row := creatingRow(0, 2)
				row.Phase = v1beta1.OMENativeInstanceRestarting
				f := gangFixture(row)
				f.pods = append(gangPods(f, 0, 1, pending...), gangPods(f, 0, 2, pending...)...)
				return f
			},
		},
		{
			name: "two pools, pods select none (no pool attribution)",
			want: []gangSummary{{"prod/svc/engine/0", "", 4, time.Minute}},
			edit: func(f *omeNativeFixture) {
				f.extra = append(f.extra, otherPoolNode())
			},
		},
		{
			name: "two pools, pods pick theirs by required node affinity",
			want: baseline,
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: requiredAffinity("nvidia.com/gpu.product", corev1.NodeSelectorOpIn, testPool),
					}}
				}
				f.extra = append(f.extra, otherPoolNode())
			},
		},
		{
			name: "two pools, pods pick theirs by node selector",
			want: baseline,
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.Spec.NodeSelector = map[string]string{"nvidia.com/gpu.product": testPool}
				}
				f.extra = append(f.extra, otherPoolNode())
			},
		},
		{
			name: "pods of 2 GPUs on nodes of 4",
			want: []gangSummary{{"prod/svc/engine/0", testPool, 2, time.Minute}},
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{nvidiaGPU: resource.MustParse("2")}
				}
			},
		},
		{
			name: "one node of 8 GPUs in a pool of 4-GPU nodes",
			want: baseline,
			edit: func(f *omeNativeFixture) {
				f.extra = append(f.extra, gpuNode("big-0", "8", nil))
			},
		},
		{
			name: "held by a gate at creation an hour ago and refused since: it waits since its creation",
			want: []gangSummary{{"prod/svc/engine/0", testPool, 4, time.Hour}},
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.Status.Conditions[0].LastTransitionTime = metav1.Time{}
				}
			},
		},
		{
			name: "created one second ago and refused at once: the condition has no transition time",
			edit: func(f *omeNativeFixture) {
				for _, pod := range f.pods {
					pod.CreationTimestamp = metav1.NewTime(buildNow.Add(-time.Second))
					pod.Status.Conditions[0].LastTransitionTime = metav1.Time{}
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *omeNativeFixture
			if tc.build != nil {
				f = tc.build()
			} else {
				f = waitingGangFixture("4")
				if tc.edit != nil {
					tc.edit(f)
				}
			}
			snap := buildOMENativeFixtureSnapshot(t, f)
			var got []gangSummary
			for _, g := range snap.WaitingGangs {
				got = append(got, gangSummary{g.Key, g.GPUPool, g.Nodes, buildNow.Sub(g.Since)})
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("gangs = %+v, want %+v", got, tc.want)
			}
			if tc.check != nil {
				tc.check(t, snap)
			}
		})
	}
}
