package inferencereplica

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReconcile_OldReplicaKeepsThePodsOfTheFinishedRoll(t *testing.T) {
	checkFinishedPodsWithCachedReplica(t, setFinishedRoll)
}

func TestReconcile_OldCreateKeepsThePodsOfTheFinishedRoll(t *testing.T) {
	checkFinishedPodsWithCachedReplica(t, func(t *testing.T, ir *v1beta1.InferenceReplica) {
		revision := targetRevisionNameFor(t, ir)
		ir.Status = v1beta1.InferenceReplicaStatus{UpdateRevision: revision, ObservedGeneration: ir.Generation}
		for index := range *ir.Spec.Replicas {
			row := workloadtypes.InstanceStatus{Index: index}
			workloadstatus.CreatingMutation(index, 1, 0, revision, metav1.Now()).Mutate(&row)
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1convert.InstanceStatusFromWorkload(row))
		}
	})
}

func checkFinishedPodsWithCachedReplica(t *testing.T, setCachedStatus func(*testing.T, *v1beta1.InferenceReplica)) {
	t.Helper()
	const count = 6
	cached := baselineIR("model-engine", "default", count)
	cached.Finalizers = []string{TeardownFinalizer}
	cached.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyInPlaceIfPossible,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(2))},
	}}
	live := cached.DeepCopy()
	live.Generation++
	live.Spec.Runners[0].Template.Spec.Containers[0].Image = "model:2"
	setCachedStatus(t, cached)
	setFinishedRoll(t, live)

	objs := []client.Object{live}
	original := make(map[types.UID]bool)
	target := query.RevisionFromName(live.Status.CurrentRevision)
	for index := range int32(count) {
		pod := podForIR(live, index, string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Labels[query.LabelRevisionHash] = target.Hash()
		pod.Spec.Containers[0].Image = live.Spec.Runners[0].Template.Spec.Containers[0].Image
		pod.Status.Phase = corev1.PodRunning
		objs = append(objs, pod, sliceForIRPod(live, pod, true))
		original[pod.UID] = true
	}
	r, c := newReconciler(t, objs...)
	key := client.ObjectKeyFromObject(cached)
	r.Client = withCachedReplica(c, cached)
	for pass := 1; pass <= 2; pass++ {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		pods := listPods(t, c, live.Namespace)
		serving := 0
		for i := range pods {
			pod := &pods[i]
			if original[pod.UID] && pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) &&
				query.RevisionFromPod(pod).Same(target) && pod.Spec.Containers[0].Image == live.Spec.Runners[0].Template.Spec.Containers[0].Image {
				serving++
			}
		}
		t.Logf("pass %d: %d pods left, %d original version 2 pods serving", pass, len(pods), serving)
		if len(pods) != count || serving != count {
			t.Errorf("pass %d: %d pods left, %d original pods serving, want all %d", pass, len(pods), serving, count)
		}
	}
}

func withCachedReplica(c client.Client, cached *v1beta1.InferenceReplica) client.Client {
	key := client.ObjectKeyFromObject(cached)
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if ir, ok := obj.(*v1beta1.InferenceReplica); ok && k == key {
				cached.DeepCopyInto(ir)
				return nil
			}
			return next.Get(ctx, k, obj, opts...)
		},
	})
}

func setFinishedRoll(t *testing.T, ir *v1beta1.InferenceReplica) {
	t.Helper()
	revision := targetRevisionNameFor(t, ir)
	count := *ir.Spec.Replicas
	rows := uniformFixtureRows(int(count))
	for i := range rows {
		rows[i].RunningRevision = revision
	}
	ir.Status = v1beta1.InferenceReplicaStatus{
		ObservedGeneration:   ir.Generation,
		CurrentRevision:      revision,
		UpdateRevision:       revision,
		InstanceStatuses:     rows,
		Replicas:             count,
		ReadyReplicas:        count,
		AvailableReplicas:    count,
		ServingReplicas:      count,
		UpdatedReplicas:      count,
		UpdatedReadyReplicas: count,
	}
}

func TestReconcile_CleanupChecksEachInstanceAgainBeforeDeletingItsPod(t *testing.T) {
	ir := baselineIR("model-engine", "default", 2)
	ir.Finalizers = []string{TeardownFinalizer}
	setFinishedRoll(t, ir)
	older := ir.DeepCopy()
	older.Spec.Runners[0].Template.Spec.Containers[0].Image = "model:older"
	revision := targetRevisionNameFor(t, older)
	var originals []*corev1.Pod
	objs := []client.Object{ir}
	for idx := range int32(2) {
		pod := podForIR(ir, idx, string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
		pod.Spec.Containers = older.Spec.Runners[0].Template.Spec.Containers
		pod.Status.Phase = corev1.PodRunning
		objs = append(objs, pod, sliceForIRPod(ir, pod, true))
		originals = append(originals, pod)
	}
	r, c := newReconciler(t, objs...)
	r.Client = withCachedReplica(c, ir.DeepCopy())
	key := client.ObjectKeyFromObject(ir)
	stored := reconcileIR(t, r, c, key, "both instances have leftover pods")
	pods := listPods(t, c, ir.Namespace)
	if len(pods) != len(originals) {
		t.Fatalf("first pass left %d pods, want both", len(pods))
	}
	for i := range pods {
		if podreadiness.IsServing(&pods[i]) {
			t.Fatalf("leftover pod %s still serves after the first pass", pods[i].Name)
		}
	}

	// The second instance now runs the older version. Its pod must survive
	// even though the replica spec and the cached row still look the same.
	statusByIndex(stored.Status.InstanceStatuses, 1).RunningRevision = revision
	if err := c.Status().Update(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	reconcileIR(t, r, c, key, "only the first instance has a leftover pod")
	pods = listPods(t, c, ir.Namespace)
	if len(pods) != 1 || pods[0].UID != originals[1].UID || pods[0].DeletionTimestamp != nil {
		t.Fatalf("second pass left %v, want only the second instance's original pod", podNames(pods))
	}
}

func TestCleanupChecksTheLiveReplicaOnceForAllSelectedInstances(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(6))
	observed := observedFromIR(cached)
	for _, tc := range []struct {
		name string
		edit func(*v1beta1.InferenceReplica)
		want bool
	}{
		{"same version and instances", func(ir *v1beta1.InferenceReplica) { ir.Status.ReadyReplicas++ }, true},
		{"new spec with the same rows", func(ir *v1beta1.InferenceReplica) { ir.Generation++ }, false},
		{"recreated replica", func(ir *v1beta1.InferenceReplica) { ir.UID = "new-owner" }, false},
		{"different rollout target", func(ir *v1beta1.InferenceReplica) { ir.Status.UpdateRevision = "model-engine-next" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := cached.DeepCopy()
			tc.edit(live)
			r, c := newColumnarReconciler(t, columnarTwin(t, live))
			reads := &countingReader{Reader: c}
			r.APIReader = reads
			pass := replicaPass{reconciler: r, ir: cached}
			if _, err := pass.buildEngineInput(t.Context()); err != nil || reads.gets != 0 {
				t.Fatalf("building the input made %d live reads, want zero, error %v", reads.gets, err)
			}
			for i := range observed.InstanceStatuses {
				current, err := pass.input.ConfirmCleanupInstance(t.Context(), &observed.InstanceStatuses[i])
				if err != nil || current != tc.want {
					t.Fatalf("instance %d: allow cleanup = %v, want %v, error %v", i, current, tc.want, err)
				}
			}
			if reads.gets != 1 {
				t.Fatalf("checking six instances made %d live reads, want one", reads.gets)
			}
		})
	}
}
