package snapshot

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

var (
	buildNow    = time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	pendingAt   = metav1.NewTime(buildNow.Add(-20 * time.Minute))
	completedAt = metav1.NewTime(buildNow.Add(-2 * time.Hour))
)

func strPtr(s string) *string { return &s }

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

// testPool is the GFD product label all test nodes carry, and therefore the
// hardware pool they resolve to.
const testPool = "NVIDIA-H100-80GB-HBM3"

func gpuNode(name string, gpus string, mutate func(*corev1.Node)) *corev1.Node {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
			"nvidia.com/gpu.product": testPool,
		}},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			"nvidia.com/gpu":   resource.MustParse(gpus),
			corev1.ResourceCPU: resource.MustParse("64"),
		}},
	}
	if mutate != nil {
		mutate(node)
	}
	return node
}

func omePod(namespace, name, node, isvc string, component string, gpus int64, ready bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc,
				constants.OMEComponentLabel:           component,
			},
		},
		Spec:   corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if gpus > 0 {
		pod.Spec.Containers = []corev1.Container{{
			Name: "main",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI),
			}},
		}}
	} else {
		pod.Spec.Containers = []corev1.Container{{Name: "main"}}
	}
	start := metav1.NewTime(buildNow.Add(-24 * time.Hour))
	pod.Status.StartTime = &start
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return pod
}

func buildTestSnapshot(t *testing.T) *ClusterSnapshot {
	t.Helper()

	requestPayload := `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"node1","requested_at":"2026-01-02T11:59:00Z","requested_by":"alfred-controller"}`
	// ackedPayload shares its UUID ("done-1") with a terminal history entry
	// below — the ack-race window where the executor has recorded the
	// terminal outcome but not yet cleared the annotation.
	ackedPayload := `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"node2","requested_at":"2026-01-02T09:00:00Z"}`

	llamaLabel := constants.GetClusterBaseModelLabel("llama")

	node1 := gpuNode("node1", "8", func(n *corev1.Node) {
		n.Annotations = map[string]string{"cluster-autoscaler.kubernetes.io/scale-down-disabled": "true"}
		n.Labels[llamaLabel] = "Ready"
		n.Labels["topology.kubernetes.io/zone"] = "z1"
	})
	node2 := gpuNode("node2", "8", func(n *corev1.Node) {
		n.Labels[llamaLabel] = "Ready"
		n.Status.Conditions = []corev1.NodeCondition{{Type: "GpuUnhealthy", Status: corev1.ConditionTrue}}
	})
	node3 := gpuNode("node3", "8", func(n *corev1.Node) {
		n.Spec.Unschedulable = true
		n.Spec.Taints = []corev1.Taint{{Key: "ToBeDeletedByClusterAutoscaler", Value: "123", Effect: corev1.TaintEffectNoSchedule}}
		n.Labels["node.kubernetes.io/preemptible"] = "true"
		n.Labels[llamaLabel] = "Updating" // not Ready
	})

	engineA1 := omePod("prod", "svc-a-engine-1", "node1", "svc-a", "engine", 2, true)
	// Requests-only pod exercises the limits→requests fallback.
	engineA2 := omePod("prod", "svc-a-engine-2", "node2", "svc-a", "engine", 0, false)
	engineA2.Spec.Containers = []corev1.Container{{
		Name: "main",
		Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			"nvidia.com/gpu": resource.MustParse("1"),
		}},
	}}
	routerA := omePod("prod", "svc-a-router-1", "node1", "svc-a", "router", 0, true)

	notebook := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "notebook-1"},
		Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{
			Name: "nb",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("3"),
			}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	deletionTime := metav1.NewTime(buildNow.Add(-time.Minute))
	terminating := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "team",
			Name:              "batch-1",
			DeletionTimestamp: &deletionTime,
			Finalizers:        []string{"test/finalizer"},
		},
		Spec: corev1.PodSpec{NodeName: "node2", Containers: []corev1.Container{{
			Name: "job",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("2"),
			}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	pending := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "svc-a-engine-pending",
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "svc-a",
				constants.OMEComponentLabel:           "engine",
			},
			CreationTimestamp: metav1.NewTime(buildNow.Add(-30 * time.Minute)),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "main",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"nvidia.com/gpu": resource.MustParse("8"),
			}},
		}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, LastTransitionTime: pendingAt,
			}},
		},
	}

	isvcA := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "prod",
			Name:      "svc-a",
			Annotations: map[string]string{
				constants.AlfredMovableAnnotationKey:         "false",
				constants.AlfredPriorityAnnotationKey:        "0.2",
				constants.AlfredCooldownMinutesAnnotationKey: "60",
				constants.AlfredTenantGroupAnnotationKey:     "team-alpha",
				migrationAnnotationKey("req-1"):              requestPayload,
				migrationAnnotationKey("done-1"):             ackedPayload,
				migrationAnnotationKey("bad-1"):              "{not-json",
			},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{},
			Model:  &v1beta1.ModelRef{Name: "llama", Kind: strPtr("ClusterBaseModel")},
		},
		Status: v1beta1.InferenceServiceStatus{
			MigrationHistory: []v1beta1.MigrationHistoryEntry{
				{
					ID: "done-1", Component: v1beta1.EngineComponent, Mode: v1beta1.MigrationModeSurge,
					Phase: v1beta1.MigrationPhaseCompleted, RequestedAt: metav1.NewTime(buildNow.Add(-3 * time.Hour)),
					CompletedAt: &completedAt,
				},
				{
					ID: "hist-1", Component: v1beta1.EngineComponent, Mode: v1beta1.MigrationModeSurge,
					Phase: v1beta1.MigrationPhaseSurgePending, RequestedAt: metav1.NewTime(buildNow.Add(-5 * time.Minute)),
				},
			},
		},
	}

	isvcPVC := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "svc-pvc"},
		Spec: v1beta1.InferenceServiceSpec{
			Engine: &v1beta1.EngineSpec{},
			Model:  &v1beta1.ModelRef{Name: "pvc-model", Kind: strPtr("BaseModel")},
		},
	}

	llama := &v1beta1.ClusterBaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "llama"},
		Spec: v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{
			StorageUri: strPtr("oci://n/ns/b/models/o/llama"),
		}},
	}
	pvcModel := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "pvc-model"},
		Spec: v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{
			StorageUri: strPtr("pvc://weights/models/llama"),
		}},
	}
	weightsPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "weights"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeName:  "pv-weights",
		},
	}
	weightsPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-weights"},
		Spec: corev1.PersistentVolumeSpec{
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"z1"},
					}},
				}},
			}},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(
			node1, node2, node3,
			engineA1, engineA2, routerA, notebook, terminating, pending,
			isvcA, isvcPVC, llama, pvcModel, weightsPVC, weightsPV,
		).
		Build()

	snap, err := Build(context.Background(), client.Reader(fakeClient), Options{
		PreemptibleLabels: []string{"node.kubernetes.io/preemptible"},
		OMENativeExecutor: OMENativeExecutorState{
			Available: true, WireVersion: "v2", RenewTime: buildNow.Add(-time.Minute), Reason: "healthy",
		},
		Now: func() time.Time { return buildNow },
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snap
}

func TestBuildNodeAccounting(t *testing.T) {
	snap := buildTestSnapshot(t)

	node1 := snap.Nodes["node1"]
	if node1 == nil {
		t.Fatal("node1 missing")
	}
	if node1.TotalGPUs != 8 || node1.AllocatedGPUs != 5 || node1.FreeGPUs != 3 {
		t.Fatalf("node1 accounting: total=%d allocated=%d free=%d, want 8/5/3", node1.TotalGPUs, node1.AllocatedGPUs, node1.FreeGPUs)
	}
	if !node1.ScaleDownDisabled || node1.Cordoned || node1.Health.State != NodeHealthClear {
		t.Fatalf("node1 flags: %+v", node1)
	}
	if len(node1.OMEPods) != 1 || len(node1.OtherOccupants) != 1 {
		t.Fatalf("node1 occupants: ome=%d other=%d, want 1/1", len(node1.OMEPods), len(node1.OtherOccupants))
	}
	if node1.GPUPool != testPool || node1.GPUResource != "nvidia.com/gpu" {
		t.Fatalf("node1 pool/resource: %q/%q", node1.GPUPool, node1.GPUResource)
	}

	node2 := snap.Nodes["node2"]
	if node2.AllocatedGPUs != 3 || node2.FreeGPUs != 5 || node2.TerminatingGPUs != 2 {
		t.Fatalf("node2 accounting: allocated=%d free=%d terminating=%d, want 3/5/2", node2.AllocatedGPUs, node2.FreeGPUs, node2.TerminatingGPUs)
	}
	if node2.Health.State != NodeHealthUnhealthy || len(node2.Health.Conditions) != 1 || node2.Health.Conditions[0].Type != "GpuUnhealthy" {
		t.Fatalf("node2 health: %+v", node2)
	}

	node3 := snap.Nodes["node3"]
	if !node3.Cordoned || !node3.ScaleDownMarked || !node3.Preemptible {
		t.Fatalf("node3 flags: %+v", node3)
	}
}

func TestBuildWorkloadsAndMigrationState(t *testing.T) {
	snap := buildTestSnapshot(t)

	svcA := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "svc-a"}]
	if svcA == nil {
		t.Fatal("svc-a missing")
	}
	if svcA.Movable {
		t.Fatal("svc-a should be movable=false from annotation")
	}
	if svcA.Priority != 0.2 || svcA.TenantGroup != "team-alpha" {
		t.Fatalf("svc-a overrides: priority=%v tenant=%q", svcA.Priority, svcA.TenantGroup)
	}
	if svcA.CooldownOverride == nil || *svcA.CooldownOverride != time.Hour {
		t.Fatalf("svc-a cooldown override: %v", svcA.CooldownOverride)
	}

	engine := svcA.Components[v1beta1.EngineComponent]
	if engine == nil || engine.DeploymentMode != constants.RawDeployment {
		t.Fatalf("engine component: %+v", engine)
	}
	if len(engine.Instances) != 2 {
		t.Fatalf("engine instances: %d, want 2 (one per RawDeployment pod)", len(engine.Instances))
	}
	if !engine.ObservationValid || !engine.Instances[0].ObservationValid || !engine.Instances[1].ObservationValid {
		t.Fatalf("Raw live-Pod observations must be structurally valid: %+v", engine)
	}
	if !snap.OMENativeExecutor.Available || snap.OMENativeExecutor.WireVersion != "v2" ||
		!snap.OMENativeExecutor.RenewTime.Equal(buildNow.Add(-time.Minute)) {
		t.Fatalf("structured executor state = %+v", snap.OMENativeExecutor)
	}
	if engine.Instances[0].Pods[0].Name != "svc-a-engine-1" || engine.Instances[0].TotalGPUs != 2 || engine.Instances[0].ReadyPods != 1 {
		t.Fatalf("instance 0: %+v", engine.Instances[0])
	}
	if engine.Instances[1].Pods[0].GPUs != 1 || engine.Instances[1].ReadyPods != 0 {
		t.Fatalf("instance 1 (requests fallback, not ready): %+v", engine.Instances[1])
	}

	// Router pods exist without a router spec: component still appears.
	router := svcA.Components[v1beta1.RouterComponent]
	if router == nil || len(router.Instances) != 1 || router.Instances[0].TotalGPUs != 0 {
		t.Fatalf("router component from pods only: %+v", router)
	}

	if svcA.LastMigration != nil {
		t.Fatalf("LastMigration = %v, want nil without authoritative IR status", svcA.LastMigration)
	}
	// ISVC migrationHistory is ignored. Both valid annotations remain active
	// until an authoritative IR status row accepts or terminates them.
	if len(svcA.ActiveMigrations) != 2 {
		t.Fatalf("ActiveMigrations: %+v, want done-1 + req-1 annotations", svcA.ActiveMigrations)
	}
	// A corrupt request annotation must stay visible, not make the
	// workload look clean.
	if reason := svcA.MalformedRequests["bad-1"]; reason == "" {
		t.Fatalf("malformed request bad-1 not surfaced: %+v", svcA.MalformedRequests)
	}
	if svcA.MigrationStateValid || svcA.MigrationStateReason != migrationStateReasonRequestInvalid {
		t.Fatalf("malformed request migration validity = %t/%q", svcA.MigrationStateValid, svcA.MigrationStateReason)
	}
	if svcA.ActiveMigrations[0].UUID != "done-1" || svcA.ActiveMigrations[0].FromNode != "node2" {
		t.Fatalf("ActiveMigrations[0]: %+v", svcA.ActiveMigrations[0])
	}
	if svcA.ActiveMigrations[1].UUID != "req-1" || svcA.ActiveMigrations[1].FromNode != "node1" || svcA.ActiveMigrations[1].Instance != 0 {
		t.Fatalf("ActiveMigrations[1]: %+v", svcA.ActiveMigrations[1])
	}
	if svcA.ActiveMigrations[1].RequestedBy != "alfred-controller" {
		t.Fatalf("ActiveMigrations[1].RequestedBy = %q", svcA.ActiveMigrations[1].RequestedBy)
	}
}

func TestBuildPendingPods(t *testing.T) {
	snap := buildTestSnapshot(t)

	if len(snap.PendingPods) != 1 {
		t.Fatalf("pending pods: %+v", snap.PendingPods)
	}
	p := snap.PendingPods[0]
	if p.GPUsNeeded != 8 || p.Virtual {
		t.Fatalf("pending pod: %+v", p)
	}
	if p.ISVC != (types.NamespacedName{Namespace: "prod", Name: "svc-a"}) {
		t.Fatalf("pending ISVC attribution: %+v", p.ISVC)
	}
	if !p.PendingSince.Equal(pendingAt.Time) {
		t.Fatalf("PendingSince = %v, want PodScheduled transition %v", p.PendingSince, pendingAt.Time)
	}
	// Single-pool cluster: demand is attributed to that pool.
	if p.GPUPool != testPool {
		t.Fatalf("pool attribution: %q, want %q", p.GPUPool, testPool)
	}
}

func TestBuildModelAvailability(t *testing.T) {
	snap := buildTestSnapshot(t)

	llama := snap.Models[ModelKey{Kind: "ClusterBaseModel", Name: "llama"}]
	if llama == nil {
		t.Fatal("llama availability missing")
	}
	if llama.Backend != BackendPerNode || llama.ResolveError != "" {
		t.Fatalf("llama: %+v", llama)
	}
	// node3's label value is Updating, so only node1/node2 are Ready.
	if len(llama.NodesReady) != 2 || llama.NodesReady[0] != "node1" || llama.NodesReady[1] != "node2" {
		t.Fatalf("llama NodesReady: %v", llama.NodesReady)
	}

	pvcModel := snap.Models[ModelKey{Kind: "BaseModel", Namespace: "prod", Name: "pvc-model"}]
	if pvcModel == nil {
		t.Fatal("pvc-model availability missing")
	}
	if pvcModel.Backend != BackendPVC || !pvcModel.VolumePinned {
		t.Fatalf("pvc-model should be PVC-backed and RWO-pinned: %+v", pvcModel)
	}
	if len(pvcModel.PVCAccessModes) != 1 || pvcModel.PVCAccessModes[0] != string(corev1.ReadWriteOnce) {
		t.Fatalf("pvc-model access modes: %v", pvcModel.PVCAccessModes)
	}
	// Zone z1 affinity reaches only node1.
	if len(pvcModel.PVCTopologyNodes) != 1 || pvcModel.PVCTopologyNodes[0] != "node1" {
		t.Fatalf("pvc-model topology: %v", pvcModel.PVCTopologyNodes)
	}
}

func TestSnapshotHelpers(t *testing.T) {
	snap := buildTestSnapshot(t)

	pools := snap.GPUPools()
	if len(pools) != 1 || pools[0] != testPool {
		t.Fatalf("GPUPools: %v", pools)
	}
	if got := len(snap.PoolNodes(testPool)); got != 3 {
		t.Fatalf("PoolNodes(%s): %d, want 3", testPool, got)
	}

	derived := snap.WithVirtualPending([]PendingPod{{Name: "virtual-1", GPUsNeeded: 8, Virtual: true}})
	if len(derived.PendingPods) != len(snap.PendingPods)+1 {
		t.Fatal("WithVirtualPending should append")
	}
	if len(snap.PendingPods) != 1 {
		t.Fatal("WithVirtualPending must not mutate the receiver")
	}
	if snap.WithVirtualPending(nil) != snap {
		t.Fatal("WithVirtualPending(nil) should return the receiver")
	}
}

func TestBuildTPUPodsOccupyNodesWithoutGPUCapacity(t *testing.T) {
	tpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "tpu-node"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			"google.com/tpu":   resource.MustParse("8"),
			corev1.ResourceCPU: resource.MustParse("64"),
		}},
	}
	withTPUs := func(pod *corev1.Pod) *corev1.Pod {
		pod.Spec.Containers = []corev1.Container{{
			Name: "main",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				"google.com/tpu": resource.MustParse("8"),
			}},
		}}
		return pod
	}
	ome := withTPUs(omePod("prod", "tpu-engine", "tpu-node", "tpu-svc", "engine", 0, true))
	other := withTPUs(omePod("batch", "tpu-job", "tpu-node", "", "", 0, true))
	other.Labels = nil
	cpuOnly := omePod("prod", "router", "tpu-node", "tpu-svc", "router", 0, true)
	pending := withTPUs(omePod("prod", "tpu-pending", "", "tpu-svc", "engine", 0, false))
	pending.Status.Phase = corev1.PodPending

	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(tpuNode, ome, other, cpuOnly, pending).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	node := snap.Nodes["tpu-node"]
	if node.TotalGPUs != 0 || node.AllocatedGPUs != 0 || node.GPUResource != "" {
		t.Fatalf("TPU chips leaked into GPU capacity: %+v", node)
	}
	if len(node.OMEPods) != 1 || node.OMEPods[0].Name != "tpu-engine" ||
		node.OMEPods[0].TPUs != 8 || node.OMEPods[0].GPUs != 0 {
		t.Fatalf("OME TPU occupancy = %+v, want only the TPU engine pod", node.OMEPods)
	}
	if len(node.OtherOccupants) != 1 || node.OtherOccupants[0].Name != "tpu-job" {
		t.Fatalf("non-OME TPU occupancy = %+v", node.OtherOccupants)
	}
	if len(snap.PendingPods) != 0 {
		t.Fatalf("pending TPU pods entered GPU pending pressure: %+v", snap.PendingPods)
	}
}

func TestBuildNodeReadsDefragmentationAnnotations(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-0", Annotations: map[string]string{
		DefragmentationFenceAnnotation: `{"drain":"d1"}`,
		HoldCordonAnnotation:           "true",
	}}}
	got := buildNode(node, &Options{})
	if got.DefragmentationFence != `{"drain":"d1"}` || !got.HoldCordon {
		t.Fatalf("node = %+v", got)
	}
	if got := buildNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}, &Options{}); got.DefragmentationFence != "" || got.HoldCordon {
		t.Fatalf("unannotated node = %+v", got)
	}
}

func TestBuildNodeReadsReadinessAndHardTaints(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"}}
	node.Spec.Taints = []corev1.Taint{
		{Key: "dedicated", Value: "blue", Effect: corev1.TaintEffectNoSchedule},
		{Key: "draining", Effect: corev1.TaintEffectNoExecute},
		{Key: "busy", Effect: corev1.TaintEffectPreferNoSchedule},
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}
	if got := buildNode(node, &Options{}); !got.NotReady || !slices.Equal(got.HardTaints, []corev1.Taint{
		{Key: "dedicated", Value: "blue", Effect: corev1.TaintEffectNoSchedule}, {Key: "draining", Effect: corev1.TaintEffectNoExecute},
	}) {
		t.Fatalf("node = %+v, want not ready with its two hard taints", got)
	}
	node.Status.Conditions[0].Status = corev1.ConditionTrue
	if got := buildNode(node, &Options{}); got.NotReady {
		t.Fatal("a Ready node was read as not ready")
	}
	if got := buildNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1"}}, &Options{}); !got.NotReady || got.HardTaints != nil {
		t.Fatalf("a node with no conditions and no taints = %+v, want not ready and no hard taint", got)
	}
}

func TestBuildNodeReadsReadinessFromTheReadyConditionOnly(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"}}
	// A healthy node: its pressure conditions are False and it is Ready.
	node.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
		{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
	}
	if buildNode(node, &Options{}).NotReady {
		t.Fatal("a healthy node was read as not ready")
	}
	// A node in trouble: a pressure condition is True and Ready is False.
	node.Status.Conditions[1].Status, node.Status.Conditions[2].Status = corev1.ConditionTrue, corev1.ConditionFalse
	if !buildNode(node, &Options{}).NotReady {
		t.Fatal("a node whose Ready condition is False was read as ready")
	}
}

func TestBuildRetainsPodPriority(t *testing.T) {
	low, unset := omePod("batch", "low", "node1", "", "", 4, true), omePod("batch", "unset", "node1", "", "", 4, true)
	low.Labels, unset.Labels = nil, nil
	priority := int32(-50)
	low.Spec.Priority = &priority

	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(gpuNode("node1", "8", nil), low, unset).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	got := map[string]int32{}
	for _, pod := range snap.Nodes["node1"].OtherOccupants {
		got[pod.Name] = pod.Priority
	}
	if want := map[string]int32{"low": -50, "unset": 0}; !maps.Equal(got, want) {
		t.Fatalf("pod priorities = %v, want %v", got, want)
	}
}

func twoPendingPods() (*ClusterSnapshot, *Instance) {
	isvc := types.NamespacedName{Namespace: "prod", Name: "svc"}
	since := buildNow.Add(-time.Minute)
	inst := &Instance{Index: 0, DesiredPods: 2, ObservationValid: true}
	pod := func() PendingPod {
		return PendingPod{
			Namespace: "prod", ISVC: isvc, Component: v1beta1.EngineComponent,
			InstanceIndex: 0, InstanceIndexValid: true,
			GPUsNeeded: 4, GPUPool: "pool", PendingSince: since, WaitsForRoom: true,
		}
	}
	snap := &ClusterSnapshot{
		Timestamp: buildNow,
		// Most nodes of the pool have 4 GPUs.
		Nodes: map[string]*Node{
			"n1":  {GPUPool: "pool", TotalGPUs: 4},
			"n2":  {GPUPool: "pool", TotalGPUs: 4},
			"big": {GPUPool: "pool", TotalGPUs: 8},
		},
		Workloads: map[types.NamespacedName]*Workload{
			isvc: {
				NamespacedName:      isvc,
				MigrationStateValid: true,
				Components: map[v1beta1.ComponentType]*Component{
					v1beta1.EngineComponent: {Instances: []*Instance{inst}},
				},
			},
		},
		PendingPods: []PendingPod{pod(), pod()},
	}
	return snap, inst
}

func TestWaitingGangsGroupingAndSizing(t *testing.T) {
	isvc := types.NamespacedName{Namespace: "prod", Name: "svc"}
	since := buildNow.Add(-time.Minute)
	east := map[string]string{"zone": "east"}
	pod := func(index int32, mutate ...func(*PendingPod)) PendingPod {
		p := PendingPod{
			Namespace: "prod", ISVC: isvc, Component: v1beta1.EngineComponent,
			InstanceIndex: index, InstanceIndexValid: true,
			GPUsNeeded: 4, GPUPool: "pool", PendingSince: since, WaitsForRoom: true,
		}
		for _, m := range mutate {
			m(&p)
		}
		return p
	}
	snap := &ClusterSnapshot{
		Timestamp: buildNow,
		Nodes: map[string]*Node{
			"n1":  {GPUPool: "pool", TotalGPUs: 4},
			"n2":  {GPUPool: "pool", TotalGPUs: 4},
			"big": {GPUPool: "pool", TotalGPUs: 8},
		},
		Workloads: map[types.NamespacedName]*Workload{
			isvc: {
				NamespacedName:      isvc,
				MigrationStateValid: true,
				Components: map[v1beta1.ComponentType]*Component{
					v1beta1.EngineComponent: {Instances: []*Instance{
						{Index: 0, DesiredPods: 3, ObservationValid: true},
						{Index: 5, DesiredPods: 2, ObservationValid: true},
						{Index: 11, DesiredPods: 2, ObservationValid: true},
						{Index: 17, DesiredPods: 2, ObservationValid: true},
					}},
				},
			},
		},
		PendingPods: []PendingPod{
			// Instance 0: three pods, duplicate selector, earlier transition on the third.
			pod(0),
			pod(0, func(p *PendingPod) { p.NodeSelector = east }),
			pod(0, func(p *PendingPod) { p.NodeSelector = east; p.PendingSince = since.Add(-time.Hour) }),
			// Instance 5: two 2-GPU pods pack onto one 4-GPU node.
			pod(5, func(p *PendingPod) { p.GPUsNeeded = 2 }),
			pod(5, func(p *PendingPod) { p.GPUsNeeded = 2 }),
			// Instance 11: sorts lexically before 5.
			pod(11),
			pod(11),
			// Instance 17: two 3-GPU pods need two 4-GPU nodes; minimum priority wins.
			pod(17, func(p *PendingPod) { p.GPUsNeeded = 3 }),
			pod(17, func(p *PendingPod) { p.GPUsNeeded, p.Priority = 3, -5 }),
		},
	}
	want := []WaitingGang{
		{
			Key: "prod/svc/engine/0", Workload: isvc, Component: v1beta1.EngineComponent, Instance: 0,
			GPUPool: "pool", Nodes: 3, Since: since.Add(-time.Hour),
			Scheduling: []PodScheduling{{}, {NodeSelector: east}},
		},
		{
			Key: "prod/svc/engine/11", Workload: isvc, Component: v1beta1.EngineComponent, Instance: 11,
			GPUPool: "pool", Nodes: 2, Since: since,
			Scheduling: []PodScheduling{{}},
		},
		{
			Key: "prod/svc/engine/17", Workload: isvc, Component: v1beta1.EngineComponent, Instance: 17,
			GPUPool: "pool", Nodes: 2, Since: since, Priority: -5,
			Scheduling: []PodScheduling{{}},
		},
		{
			Key: "prod/svc/engine/5", Workload: isvc, Component: v1beta1.EngineComponent, Instance: 5,
			GPUPool: "pool", Nodes: 1, Since: since,
			Scheduling: []PodScheduling{{}},
		},
	}
	if got := waitingGangs(snap); !reflect.DeepEqual(got, want) {
		t.Fatalf("waiting gangs = %+v\nwant %+v", got, want)
	}
}

func TestWaitingGangsPreemptionAndTolerations(t *testing.T) {
	snap, _ := twoPendingPods()
	tol := []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}}
	snap.PendingPods[0].NeverPreempts = true
	snap.PendingPods[0].NodeSelector = map[string]string{"zone": "east"}
	snap.PendingPods[1].NodeSelector = map[string]string{"zone": "east"}
	snap.PendingPods[1].Tolerations = tol

	got := waitingGangs(snap)
	if len(got) != 1 {
		t.Fatalf("gang count = %d, want 1", len(got))
	}
	wantScheduling := []PodScheduling{
		{NodeSelector: map[string]string{"zone": "east"}},
		{NodeSelector: map[string]string{"zone": "east"}, Tolerations: tol},
	}
	if !got[0].NeverPreempts || !reflect.DeepEqual(got[0].Scheduling, wantScheduling) {
		t.Fatalf("gang = %+v, want NeverPreempts=true and scheduling %+v", got[0], wantScheduling)
	}
}

func TestWaitingGangsEligibility(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Instance, []PendingPod)
		want int
	}{
		{"complete", nil, 1},
		{"settled at boundary", func(_ *Instance, p []PendingPod) {
			p[0].PendingSince = buildNow.Add(-gangSettle)
			p[1].PendingSince = buildNow.Add(-gangSettle)
		}, 1},
		{"not settled", func(_ *Instance, p []PendingPod) {
			p[0].PendingSince = buildNow.Add(-gangSettle + time.Second)
			p[1].PendingSince = buildNow.Add(-gangSettle + time.Second)
		}, 0},
		{"one not waiting", func(_ *Instance, p []PendingPod) { p[1].WaitsForRoom = false }, 0},
		{"mixed pools", func(_ *Instance, p []PendingPod) { p[1].GPUPool = "other" }, 0},
		{"missing member", func(i *Instance, _ []PendingPod) { i.DesiredPods = 3 }, 0},
		{"extra pending pod", func(i *Instance, _ []PendingPod) { i.DesiredPods = 1 }, 0},
		{"bound member", func(i *Instance, _ []PendingPod) { i.Pods = []PodInfo{{Node: "n1"}} }, 0},
		{"deleting instance", func(i *Instance, _ []PendingPod) { i.Phase = v1beta1.OMENativeInstanceDeleting }, 0},
		{"invalid observation", func(i *Instance, _ []PendingPod) { i.ObservationValid = false }, 0},
		{"invalid instance index", func(_ *Instance, p []PendingPod) {
			p[0].InstanceIndexValid = false
			p[1].InstanceIndexValid = false
		}, 0},
		{"virtual pending pods", func(_ *Instance, p []PendingPod) {
			p[0].Virtual = true
			p[1].Virtual = true
		}, 0},
		{"oversized pod", func(_ *Instance, p []PendingPod) { p[1].GPUsNeeded = 8 }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap, inst := twoPendingPods()
			if tc.edit != nil {
				tc.edit(inst, snap.PendingPods)
			}
			if got := len(waitingGangs(snap)); got != tc.want {
				t.Fatalf("gang count = %d, want %d", got, tc.want)
			}
		})
	}

	isvc := types.NamespacedName{Namespace: "prod", Name: "svc"}
	deleted := metav1.NewTime(buildNow)
	for _, tc := range []struct {
		name string
		edit func(*ClusterSnapshot)
	}{
		{"single pod", func(s *ClusterSnapshot) {
			s.Workloads[isvc].Components[v1beta1.EngineComponent].Instances[0].DesiredPods = 1
			s.PendingPods = s.PendingPods[:1]
		}},
		{"unlisted instance", func(s *ClusterSnapshot) {
			s.Workloads[isvc].Components[v1beta1.EngineComponent].Instances = nil
		}},
		{"missing workload", func(s *ClusterSnapshot) {
			delete(s.Workloads, isvc)
		}},
		{"unreadable migration state", func(s *ClusterSnapshot) {
			s.Workloads[isvc].MigrationStateValid = false
		}},
		{"active migration", func(s *ClusterSnapshot) {
			s.Workloads[isvc].ActiveMigrations = []InFlight{{UUID: "u"}}
		}},
		{"deleting workload", func(s *ClusterSnapshot) {
			s.Workloads[isvc].ISVC = &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &deleted},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap, _ := twoPendingPods()
			tc.edit(snap)
			if got := len(waitingGangs(snap)); got != 0 {
				t.Fatalf("gang count = %d, want 0", got)
			}
		})
	}
}

func TestBuildMarksThePendingPodsThatWaitForRoom(t *testing.T) {
	pending := func(name string, mutate func(*corev1.Pod)) *corev1.Pod {
		pod := omePod("prod", name, "", "svc", "engine", 4, false)
		pod.Status.Phase = corev1.PodPending
		pod.Labels[constants.OMEInstanceIndexLabel] = "3"
		mutate(pod)
		return pod
	}
	gated := pending("gated", func(p *corev1.Pod) {
		p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonSchedulingGated}}
	})
	stuck := pending("stuck", func(p *corev1.Pod) {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	})
	unindexed := pending("unindexed", func(p *corev1.Pod) {
		delete(p.Labels, constants.OMEInstanceIndexLabel)
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	})
	untried := pending("untried", func(*corev1.Pod) {})
	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(gpuNode("node1", "8", nil), gated, stuck, unindexed, untried).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, p := range snap.PendingPods {
		if p.Name == "unindexed" {
			if p.Component != v1beta1.EngineComponent || p.InstanceIndexValid {
				t.Errorf("pending pod %s = %+v, want unindexed engine pod", p.Name, p)
			}
		} else if p.Component != v1beta1.EngineComponent || !p.InstanceIndexValid || p.InstanceIndex != 3 {
			t.Errorf("pending pod %s = %+v, want engine Instance 3", p.Name, p)
		}
		got[p.Name] = p.WaitsForRoom
	}
	want := map[string]bool{"gated": false, "stuck": true, "unindexed": true, "untried": false}
	if !maps.Equal(got, want) {
		t.Fatalf("pending pods that wait for room = %v, want %v", got, want)
	}
}

func TestBuildReadsWhereAnAcceleratorPodMayRunAndWhetherItPreempts(t *testing.T) {
	never, lower := corev1.PreemptNever, corev1.PreemptLowerPriority
	affinity := requiredAffinity("zone", corev1.NodeSelectorOpIn, "east")
	neverPod := omePod("prod", "never", "node1", "svc", "engine", 2, true)
	neverPod.Spec.PreemptionPolicy = &never
	lowerPod := omePod("prod", "lower", "node1", "svc", "engine", 2, true)
	lowerPod.Spec.PreemptionPolicy = &lower
	unsetPod := omePod("prod", "unset", "node1", "svc", "engine", 2, true)
	pending := omePod("prod", "pending", "", "svc", "engine", 4, false)
	pending.Status.Phase = corev1.PodPending
	pending.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: affinity}}
	reader := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(gpuNode("node1", "8", nil), neverPod, lowerPod, unsetPod, pending).Build()
	snap, err := Build(context.Background(), reader, Options{Now: func() time.Time { return buildNow }})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, p := range snap.Nodes["node1"].OMEPods {
		got[p.Name] = p.NeverPreempts
	}
	want := map[string]bool{"never": true, "lower": false, "unset": false}
	if !maps.Equal(got, want) {
		t.Errorf("NeverPreempts = %v, want %v", got, want)
	}
	if len(snap.PendingPods) != 1 || !reflect.DeepEqual(snap.PendingPods[0].RequiredNodeAffinity, affinity) {
		t.Errorf("pending pods = %+v, want the one with its required node affinity", snap.PendingPods)
	}
}

func TestNodesFor(t *testing.T) {
	for _, tc := range []struct {
		pods []int64
		size int64
		want int
	}{
		{[]int64{4, 4, 4}, 4, 3},
		{[]int64{2, 2}, 4, 1},
		{[]int64{1, 1, 1, 1, 1}, 4, 2},
		// No two pods of 6 GPUs share a node of 8, though their GPUs add up
		// to three nodes.
		{[]int64{6, 6, 6, 6}, 8, 4},
		// A node of 8 GPUs holds two pods of 3: five pods need three nodes.
		{[]int64{3, 3, 3, 3, 3}, 8, 3},
		{[]int64{2, 3, 3}, 4, 3},
		{[]int64{1, 3, 2, 2}, 4, 2},
	} {
		if got := nodesFor(tc.pods, tc.size); got != tc.want {
			t.Errorf("nodesFor(%v, %d) = %d, want %d", tc.pods, tc.size, got, tc.want)
		}
	}
}
