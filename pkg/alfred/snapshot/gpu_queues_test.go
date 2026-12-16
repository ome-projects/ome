package snapshot

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

const nvidiaGPU = corev1.ResourceName(constants.NvidiaGPUResourceType)

func queuedGPUPod(name, queue string) *corev1.Pod {
	pod := omePod("prod", name, "node1", "svc-g", "engine", 4, true)
	pod.Labels[constants.KueueQueueLabelKey] = queue
	return pod
}

// With GPUQuota off the snapshot records no queue for a GPU pod, and nothing
// in it tells the policy that queues were not looked at.
func TestASnapshotWithoutGPUQuotaRecordsNoQueue(t *testing.T) {
	cq := reserving(clusterQueue("cq", "", flavor("gb", quota(nvidiaGPU, "8", "", ""))), "gb", nvidiaGPU, "8")
	c := kueueScheme(t).WithObjects(gpuNode("node1", "8", nil), queuedGPUPod("p", "lq"), localQueue("lq", "cq"), &cq, resourceFlavor("gb")).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c})
	if err != nil {
		t.Fatal(err)
	}
	if pod := snap.Nodes["node1"].OMEPods[0]; pod.KueueQueue != "" || len(snap.Kueue.ClusterQueues) != 0 || snap.GPUQueuesRead {
		t.Fatalf("recorded queue %q, %d queues read, GPU queues read = %t; want none", pod.KueueQueue, len(snap.Kueue.ClusterQueues), snap.GPUQueuesRead)
	}
}
