package snapshot

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/constants"
)

// Pods that share nodes need the nodes their GPUs fill, rounded up.
func TestAGangOfSmallPodsNeedsTheNodesItsGPUsFill(t *testing.T) {
	f := waitingGangFixture("2")
	f.pods = f.pods[:3]
	f.ir.Spec.Runners[1].Size = 2
	snap := buildOMENativeFixtureSnapshot(t, f)
	if len(snap.WaitingGangs) != 1 || snap.WaitingGangs[0].Nodes != 2 {
		t.Fatalf("waiting gangs = %+v, want one gang of 2 nodes: three pods of 2 GPUs on nodes of 4", snap.WaitingGangs)
	}
}

// Pending gang pods whose InferenceService is gone are no gang.
func TestPendingPodsWithoutTheirInferenceServiceAreNoGang(t *testing.T) {
	f := waitingGangFixture("4")
	for _, pod := range f.pods {
		pod.Labels[constants.InferenceServicePodLabelKey] = "gone"
		pod.OwnerReferences = nil
	}
	if snap := buildOMENativeFixtureSnapshot(t, f); len(snap.WaitingGangs) != 0 {
		t.Fatalf("waiting gangs = %+v, want none", snap.WaitingGangs)
	}
}

// Build keeps the tolerations of accelerator pods.
func TestBuildKeepsTheTolerationsOfAcceleratorPods(t *testing.T) {
	pod := omePod("prod", "svc-engine-0", "node1", "svc", "engine", 4, true)
	pod.Spec.Tolerations = []corev1.Toleration{{Key: "team", Operator: corev1.TolerationOpExists}}
	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(gpuNode("node1", "4", nil), pod).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatal(err)
	}
	got := snap.Nodes["node1"].OMEPods[0]
	if !got.Tolerates(corev1.Taint{Key: "team", Value: "blue", Effect: corev1.TaintEffectNoSchedule}) {
		t.Fatalf("pod = %+v, want its toleration of team kept", got)
	}
}

// Tolerates reads a toleration as the scheduler does.
func TestToleratesReadsOperatorValueAndEffect(t *testing.T) {
	taint := corev1.Taint{Key: "team", Value: "blue", Effect: corev1.TaintEffectNoSchedule}
	for name, tc := range map[string]struct {
		toleration corev1.Toleration
		want       bool
	}{
		"Exists, any effect":        {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpExists}, true},
		"Exists, the effect":        {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}, true},
		"Exists, another effect":    {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}, false},
		"Exists, every key":         {corev1.Toleration{Operator: corev1.TolerationOpExists}, true},
		"Equal, the value":          {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpEqual, Value: "blue"}, true},
		"Equal, another value":      {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpEqual, Value: "red"}, false},
		"no operator, the value":    {corev1.Toleration{Key: "team", Value: "blue"}, true},
		"no operator, no value":     {corev1.Toleration{Key: "team"}, false},
		"Exists, another key":       {corev1.Toleration{Key: "tier", Operator: corev1.TolerationOpExists}, false},
		"Equal, the value, PreferN": {corev1.Toleration{Key: "team", Operator: corev1.TolerationOpEqual, Value: "blue", Effect: corev1.TaintEffectPreferNoSchedule}, false},
	} {
		pod := PodInfo{Tolerations: []corev1.Toleration{tc.toleration}}
		if got := pod.Tolerates(taint); got != tc.want {
			t.Errorf("%s: Tolerates = %v, want %v", name, got, tc.want)
		}
	}
	if (&PodInfo{}).Tolerates(taint) {
		t.Error("a pod with no toleration tolerates the taint")
	}
}

// Equal taints are equal map keys, whenever each was added.
func TestBuildNodeDropsWhenATaintWasAdded(t *testing.T) {
	node := gpuNode("node1", "4", nil)
	added := metav1.NewTime(buildNow)
	node.Spec.Taints = []corev1.Taint{{Key: "team", Value: "blue", Effect: corev1.TaintEffectNoExecute, TimeAdded: &added}}
	got := buildNode(node, &Options{}).HardTaints
	if want := (corev1.Taint{Key: "team", Value: "blue", Effect: corev1.TaintEffectNoExecute}); len(got) != 1 || got[0] != want {
		t.Fatalf("hard taints = %+v, want %+v", got, want)
	}
}

// GPU headroom counts the quota a Cohort holds itself.
func TestGPUHeadroomCountsTheQuotaOfTheCohort(t *testing.T) {
	cq := reserving(clusterQueue("cq", "root", flavor("gb", quota(nvidiaGPU, "8", "", ""))), "gb", nvidiaGPU, "8")
	root := cohort("root", "", flavor("gb", quota(nvidiaGPU, "12", "", "")))
	c := kueueScheme(t).WithObjects(gpuNode("node1", "8", nil), queuedGPUPod("p", "lq"), localQueue("lq", "cq"), &cq, &root, resourceFlavor("gb")).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c, GPUQuota: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := snap.Kueue.GPUHeadroom("cq", nvidiaGPU); got != 12 {
		t.Fatalf("GPUHeadroom = %d, want 12: the queue is full and its cohort holds 12 GPUs", got)
	}
}

// Every GPU resource the nodes offer is read.
func TestGPUHeadroomIsReadForEveryGPUResource(t *testing.T) {
	const amd = corev1.ResourceName("amd.com/gpu")
	cq := clusterQueue("cq", "", flavor("f", quota(nvidiaGPU, "8", "", ""), quota(amd, "6", "", "")))
	other := gpuNode("node2", "4", nil)
	other.Status.Allocatable = corev1.ResourceList{amd: resource.MustParse("4")}
	c := kueueScheme(t).WithObjects(gpuNode("node1", "8", nil), other, queuedGPUPod("p", "lq"), localQueue("lq", "cq"), &cq, resourceFlavor("f")).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c, GPUQuota: true})
	if err != nil {
		t.Fatal(err)
	}
	if a, b := snap.Kueue.GPUHeadroom("cq", nvidiaGPU), snap.Kueue.GPUHeadroom("cq", amd); a != 8 || b != 6 {
		t.Fatalf("GPUHeadroom = %d and %d, want 8 and 6", a, b)
	}
}
