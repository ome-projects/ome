package inferencereplica

import (
	"context"
	"flag"
	"fmt"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

var updateKueueRelease = flag.Bool("update-kueue-release", false, "record the Kueue pod group release budgets")

// Each sample reads the same pods. The client builds the patch OME would send
// and counts writes without applying them, so each sample can release the same pod.
type kueueReleaseBudgetClient struct {
	client.Client
	pods    *fakeclient.MemoryReader
	patches int
	deletes int
}

func (c *kueueReleaseBudgetClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.pods.List(ctx, list, opts...)
}

func (c *kueueReleaseBudgetClient) Patch(_ context.Context, obj client.Object, patch client.Patch, _ ...client.PatchOption) error {
	c.patches++
	_, err := patch.Data(obj)
	return err
}

func (c *kueueReleaseBudgetClient) Delete(context.Context, client.Object, ...client.DeleteOption) error {
	c.deletes++
	return nil
}

// Queued gangs have one group per Instance. At a single-pod shape, the deleting
// pod is the last observed member of a group, alongside ordinary single-pod Instances.
func kueueReleaseBudgetPods(ir *v1beta1.InferenceReplica, shape statusPublicationShape, deleting bool) []*corev1.Pod {
	pods := statusPublicationPods(ir, shape)
	if deleting && shape.pods == 1 {
		pods[0] = statusPublicationPods(ir, statusPublicationShape{instances: 1, pods: 2})[0]
	}
	for i, pod := range pods {
		pod.OwnerReferences[0] = *metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind(irKind))
		pod.ResourceVersion = "1"
		if shape.pods > 1 || (deleting && i == 0) {
			index := int32(i / shape.pods)
			pod.Labels[constants.KueueQueueLabelKey] = "queue-a"
			pod.Labels[constants.KueuePodGroupNameLabelKey] = query.KueuePodGroupName(ir.NamePrefix(), workloadtypes.ComponentEngine, index, 1)
			pod.Finalizers = []string{constants.KueuePodFinalizer}
		}
	}
	return pods
}

func newKueueReleasePass(t testing.TB, shape statusPublicationShape, deleting bool) func() {
	t.Helper()
	ir := podGroupTestReplica()
	pods := kueueReleaseBudgetPods(ir, shape, deleting)
	first := pods[0]
	wantPatches, wantDeletes := 0, 0
	if deleting {
		now := metav1.Now()
		first.DeletionTimestamp = &now
		wantPatches = 1
		if shape.pods == 1 {
			wantDeletes = 1
		}
	}
	objects := make([]client.Object, len(pods))
	for i, pod := range pods {
		objects[i] = pod
	}
	c := &kueueReleaseBudgetClient{pods: fakeclient.ReadFromMemory(objects...)}
	live := fakeclient.ReadFromMemory()
	if group := first.Labels[constants.KueuePodGroupNameLabelKey]; group != "" {
		live = fakeclient.ReadFromMemory(groupWorkload(group, pods[:shape.pods]...))
	}
	r := &Reconciler{Client: c, APIReader: live}
	ctx := t.Context()
	return func() {
		c.patches, c.deletes, c.pods.Lists = 0, 0, 0
		if err := r.releaseKueuePodGroups(ctx, ir); err != nil {
			t.Fatal(err)
		}
		if c.pods.Lists != 1 || c.pods.Copies != 0 || c.patches != wantPatches || c.deletes != wantDeletes {
			t.Fatalf("got %d pod lists, %d pod copies, %d patches and %d deletes, want 1, 0, %d and %d",
				c.pods.Lists, c.pods.Copies, c.patches, c.deletes, wantPatches, wantDeletes)
		}
	}
}

func TestKueuePodGroupReleaseStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "kueue_release_allocations.json"), *updateKueueRelease)
	defer golden.Close()
	for _, shape := range statusPublicationShapes() {
		for _, state := range []string{"at-rest", "one-deleting"} {
			name := fmt.Sprintf("%dx%d/%s", shape.instances, shape.pods, state)
			t.Run(name, func(t *testing.T) {
				allocations, bytes := allocbudget.Smallest(newKueueReleasePass(t, shape, state == "one-deleting"))
				golden.CheckCount(name+"/allocations", allocations)
				golden.CheckCount(name+"/bytes", bytes)
			})
		}
	}
}

func BenchmarkKueuePodGroupRelease(b *testing.B) {
	for _, shape := range statusPublicationShapes() {
		for _, state := range []string{"at-rest", "one-deleting"} {
			name := fmt.Sprintf("%dx%d/%s", shape.instances, shape.pods, state)
			b.Run(name, func(b *testing.B) {
				run := newKueueReleasePass(b, shape, state == "one-deleting")
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
			})
		}
	}
}
