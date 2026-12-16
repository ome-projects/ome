package podcache

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, kueuev1beta2.AddToScheme, v1beta1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestTransform(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	controller := true
	priority := int32(-50)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "p",
			UID:         "source-pod-uid",
			Labels:      map[string]string{"keep": "me"},
			Annotations: map[string]string{"drop": "me"},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kubelet"},
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "noncontroller", UID: "ignored"},
				{
					APIVersion: "ome.io/v1beta1",
					Kind:       "InferenceReplica",
					Name:       "ir-0",
					UID:        "controller-uid",
					Controller: &controller,
				},
			},
		},
		Spec: corev1.PodSpec{
			NodeName:     "node1",
			NodeSelector: map[string]string{"pool": "h100"},
			Priority:     &priority,
			Containers: []corev1.Container{{
				Name:    "main",
				Command: []string{"serve"},
				Env:     []corev1.EnvVar{{Name: "X", Value: "1"}},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					"nvidia.com/gpu": resource.MustParse("2"),
				}},
				VolumeMounts: []corev1.VolumeMount{{Name: "v"}},
			}},
			InitContainers: []corev1.Container{{
				Name:          "sidecar",
				RestartPolicy: &always,
				Env:           []corev1.EnvVar{{Name: "Y", Value: "2"}},
			}},
			Volumes:     []corev1.Volume{{Name: "v"}},
			Tolerations: []corev1.Toleration{{Key: "gpu"}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "main"}},
		},
	}

	out, err := Transform(pod)
	if err != nil {
		t.Fatal(err)
	}
	got := out.(*corev1.Pod)

	// Stripped: everything the snapshot never reads.
	if got.Annotations != nil || got.ManagedFields != nil {
		t.Fatalf("metadata not stripped: %+v", got.ObjectMeta)
	}
	if len(got.OwnerReferences) != 1 {
		t.Fatalf("owner references = %+v, want only controller", got.OwnerReferences)
	}
	owner := got.OwnerReferences[0]
	if owner.APIVersion != "ome.io/v1beta1" || owner.Kind != "InferenceReplica" ||
		owner.Name != "ir-0" || owner.UID != "controller-uid" ||
		owner.Controller == nil || !*owner.Controller {
		t.Fatalf("controller owner not preserved exactly: %+v", owner)
	}
	if got.Spec.Volumes != nil {
		t.Fatalf("spec not stripped: %+v", got.Spec)
	}
	// A pod that requests GPUs keeps its tolerations: they say which nodes
	// it may run on.
	if want := []corev1.Toleration{{Key: "gpu"}}; !reflect.DeepEqual(got.Spec.Tolerations, want) {
		t.Fatalf("tolerations = %+v, want %+v", got.Spec.Tolerations, want)
	}
	plain := &corev1.Pod{Spec: corev1.PodSpec{
		Containers:  []corev1.Container{{Name: "main"}},
		Tolerations: []corev1.Toleration{{Key: "gpu"}},
	}}
	if out, _ := Transform(plain); out.(*corev1.Pod).Spec.Tolerations != nil {
		t.Fatalf("a pod with no accelerator keeps its tolerations: %+v", out)
	}
	if c := got.Spec.Containers[0]; c.Command != nil || c.Env != nil || c.VolumeMounts != nil {
		t.Fatalf("container not stripped: %+v", c)
	}
	if got.Spec.InitContainers[0].Env != nil {
		t.Fatalf("init container not stripped: %+v", got.Spec.InitContainers[0])
	}
	if got.Status.ContainerStatuses != nil {
		t.Fatalf("status not stripped: %+v", got.Status)
	}

	// Kept: everything the snapshot reads.
	if got.UID != "source-pod-uid" || got.Labels["keep"] != "me" || got.Spec.NodeName != "node1" || got.Spec.NodeSelector["pool"] != "h100" {
		t.Fatalf("needed fields lost: %+v", got)
	}
	if got.Spec.Containers[0].Resources.Limits.Name("nvidia.com/gpu", resource.DecimalSI).Value() != 2 {
		t.Fatalf("resources lost: %+v", got.Spec.Containers[0].Resources)
	}
	if got.Spec.InitContainers[0].RestartPolicy == nil {
		t.Fatal("sidecar restart policy lost (GPU accounting needs it)")
	}
	if got.Spec.Priority == nil || *got.Spec.Priority != -50 {
		t.Fatalf("priority lost (domain defragmentation reads it): %v", got.Spec.Priority)
	}
	if got.Status.Phase != corev1.PodRunning {
		t.Fatalf("phase lost: %+v", got.Status)
	}

	// Non-pod objects pass through untouched.
	cm := &corev1.ConfigMap{}
	if out, err := Transform(cm); err != nil || out != cm {
		t.Fatalf("non-pod transform: %v %v", out, err)
	}
}

func TestTransformStripsNonControllerOwners(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "observer", UID: "observer-uid"},
		},
	}}

	out, err := Transform(pod)
	if err != nil {
		t.Fatal(err)
	}
	if owners := out.(*corev1.Pod).OwnerReferences; len(owners) != 0 {
		t.Fatalf("non-controller owners retained: %+v", owners)
	}
}

// tpuSlicePod is a slice-provisioned pod that requests resourceName, with an
// extra annotation and node affinity beyond what TPU slice moves read.
func tpuSlicePod(resourceName corev1.ResourceName) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "svc-engine-0",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "svc",
				constants.OMEComponentLabel:           "engine",
			},
			Annotations: map[string]string{
				constants.TPUSliceProvisioningAnnotationKey: "true",
				"example.com/other":                         "x",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:     "tpu-1",
			NodeSelector: map[string]string{"cloud.google.com/gke-tpu-topology": "2x2x2"},
			Affinity: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a"}},
						}}},
					},
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{Weight: 1}},
				},
				PodAntiAffinity: &corev1.PodAntiAffinity{},
			},
			Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{resourceName: resource.MustParse("4")},
			}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// TestPodCacheTransformKeepsTPUSliceFields checks a TPU pod keeps only the
// slice-provisioning annotation and the required node affinity, a GPU pod
// only the required node affinity, and other pods neither.
func TestTransformKeepsTPUSliceFields(t *testing.T) {
	source := tpuSlicePod("google.com/tpu")
	out, err := Transform(source.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	got := out.(*corev1.Pod)
	if want := map[string]string{constants.TPUSliceProvisioningAnnotationKey: "true"}; !reflect.DeepEqual(got.Annotations, want) {
		t.Fatalf("annotations = %v, want %v", got.Annotations, want)
	}
	want := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: source.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
	}}
	if !reflect.DeepEqual(got.Spec.Affinity, want) {
		t.Fatalf("affinity = %+v, want only the required node affinity", got.Spec.Affinity)
	}

	bare := tpuSlicePod("google.com/tpu")
	bare.Annotations, bare.Spec.Affinity = map[string]string{"example.com/other": "x"}, nil
	if out, _ := Transform(bare); out.(*corev1.Pod).Annotations != nil || out.(*corev1.Pod).Spec.Affinity != nil {
		t.Fatalf("a TPU pod without the fields must keep none: %+v", out)
	}
	if out, _ := Transform(tpuSlicePod("nvidia.com/gpu")); out.(*corev1.Pod).Annotations != nil || !reflect.DeepEqual(out.(*corev1.Pod).Spec.Affinity, want) {
		t.Fatalf("a GPU pod must keep no annotation and only the required node affinity: %+v", out)
	}
	if out, _ := Transform(tpuSlicePod("cpu")); out.(*corev1.Pod).Annotations != nil || out.(*corev1.Pod).Spec.Affinity != nil {
		t.Fatalf("a pod with no accelerator must keep no annotation or affinity: %+v", out)
	}
}

// TestCachedTPUPodStaysSliceProvisioned builds a snapshot from a pod after the
// cache transform, as the live informer does, and checks the TPU slice fields
// and the Kueue queue label survive, and that Alfred's scheme reads Kueue's
// queues.
func TestCachedTPUPodStaysSliceProvisioned(t *testing.T) {
	source := tpuSlicePod("google.com/tpu")
	source.Labels[constants.KueueQueueLabelKey] = "lq"
	cached, err := Transform(source.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}
	active := []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Reason: "Ready"}}
	lq := &kueuev1beta2.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "lq"},
		Spec: kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq"}, Status: kueuev1beta2.LocalQueueStatus{Conditions: active}}
	cq := &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq"}, Status: kueuev1beta2.ClusterQueueStatus{Conditions: active}}
	cl := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node, cached.(*corev1.Pod), lq, cq).Build()
	snap, err := snapshot.Build(context.Background(), cl, snapshot.Options{KueueReader: cl})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resolved := snap.Kueue.ClusterQueue("prod", "lq"); !resolved {
		t.Fatalf("Kueue = %+v, want the cached pod's queue resolved", snap.Kueue)
	}
	var got *snapshot.PodInfo
	for i := range snap.Nodes["tpu-1"].OMEPods {
		if p := &snap.Nodes["tpu-1"].OMEPods[i]; p.Name == source.Name {
			got = p
		}
	}
	if got == nil || !got.TPUSliceProvisioned || got.KueueQueue != "lq" || got.NodeSelector["cloud.google.com/gke-tpu-topology"] != "2x2x2" ||
		!reflect.DeepEqual(got.RequiredNodeAffinity, source.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution) {
		t.Fatalf("cached TPU pod lost the fields TPU slice moves read: %+v", got)
	}
}
