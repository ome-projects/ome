package inferencereplica

import (
	"context"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

// Each list keeps its original objects even if a later write replaces a pod in the cache.
type observedPodList struct {
	list   *corev1.PodList
	before *corev1.PodList
}

type replicaPodListReader struct {
	client.Client
	lists  []observedPodList
	copied int
}

func (r *replicaPodListReader) List(ctx context.Context, obj client.ObjectList, opts ...client.ListOption) error {
	if err := r.Client.List(ctx, obj, opts...); err != nil {
		return err
	}
	if pods, ok := obj.(*corev1.PodList); ok {
		options := (&client.ListOptions{}).ApplyOptions(opts)
		if options.UnsafeDisableDeepCopy == nil || !*options.UnsafeDisableDeepCopy {
			r.copied += len(pods.Items)
		}
		r.lists = append(r.lists, observedPodList{pods, pods.DeepCopy()})
	}
	return nil
}

func (r *replicaPodListReader) checkUnchanged(t *testing.T) {
	t.Helper()
	for _, read := range r.lists {
		if len(read.list.Items) != len(read.before.Items) {
			t.Fatalf("the pass changed a list of %d pods to %d", len(read.before.Items), len(read.list.Items))
		}
		for i := range read.before.Items {
			pod := &read.before.Items[i]
			if !reflect.DeepEqual(pod, &read.list.Items[i]) {
				t.Fatalf("the pass changed listed pod %s at version %s", pod.Name, pod.ResourceVersion)
			}
		}
	}
}

func (r *replicaPodListReader) checkReads(t *testing.T, lists, pods int) {
	t.Helper()
	if len(r.lists) != lists || r.copied != 0 {
		t.Fatalf("the pass made %d lists and copied %d pods, want %d lists and zero copies", len(r.lists), r.copied, lists)
	}
	for _, read := range r.lists {
		if len(read.list.Items) != pods {
			t.Fatalf("the cache listed %d pods, want %d", len(read.list.Items), pods)
		}
	}
	r.checkUnchanged(t)
}

func TestReplicaPassLeavesListedPodsUnchanged(t *testing.T) {
	for _, shape := range fleetfixture.Shapes() {
		t.Run(shape.Name, func(t *testing.T) {
			reads := &replicaPodListReader{}
			pass, _ := newFleetPass(t, shape, func(r *Reconciler) {
				reads.Client = r.Client
				r.Client = reads
			})
			reads.checkUnchanged(t)
			reads.lists, reads.copied = nil, 0
			pass.Ops.Reset()
			pass.Run(t)
			if fleetfixture.Writes(pass.Ops.APIServer()) != 0 {
				t.Fatalf("pass at rest sent writes: %v", pass.Ops.APIServer())
			}
			count := shape.Instances * shape.Pods
			reads.checkReads(t, 2, count)

			// A running pod can lose its serving condition while its containers stay ready.
			pod := reads.lists[0].list.Items[0].DeepCopy()
			for i, condition := range pod.Status.Conditions {
				if condition.Type == query.ServingConditionType {
					pod.Status.Conditions = append(pod.Status.Conditions[:i], pod.Status.Conditions[i+1:]...)
					break
				}
			}
			if err := reads.Status().Update(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
			reads.lists, reads.copied = nil, 0
			pass.Ops.Reset()
			pass.Run(t)
			if pass.Ops.APIServer()["status-patch/Pod"] != 1 {
				t.Fatalf("pass restoring the serving condition sent requests %v", pass.Ops.APIServer())
			}
			reads.checkReads(t, 3, count)
			for i, read := range reads.lists {
				items := read.list.Items
				pos := slices.IndexFunc(items, func(p corev1.Pod) bool { return p.UID == pod.UID })
				if pos < 0 || podreadiness.IsServing(&items[pos]) != (i > 0) {
					t.Errorf("list %d missing pod %s with serving=%t", i, pod.UID, i > 0)
				}
			}
		})
	}
}
