package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/tpuslice"
	"sigs.k8s.io/ome/pkg/tpuslice/gke"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// newCountingStatusClient builds a fake client over objs that counts
// status-subresource Update calls, optionally failing the first
// failFirst of them with a Conflict.
func newCountingStatusClient(t *testing.T, failFirst int, objs ...client.Object) (client.Client, *int) {
	t.Helper()
	writes := new(int)
	funcs := interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			assertCompactInferenceReplicaWrite(t, obj)
			*writes++
			if *writes <= failFirst {
				return apierrors.NewConflict(
					schema.GroupResource{Group: "ome.io", Resource: "inferencereplicas"},
					obj.GetName(), fmt.Errorf("the object has been modified"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithInterceptorFuncs(funcs).
		Build(), writes
}

func assertCompactInferenceReplicaWrite(t *testing.T, obj client.Object) {
	t.Helper()
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return
	}
	for _, status := range ir.Status.InstanceStatuses {
		if status.ReadyPodCount != 0 || status.ScheduledPodCount != 0 || status.NodesOccupied != nil {
			t.Fatalf("status write for Instance %d persisted Pod-derived observations: %+v", status.Index, status)
		}
	}
	body, err := json.Marshal(ir)
	if err != nil {
		t.Fatalf("marshal status write: %v", err)
	}
	for _, field := range []string{"readyPodCount", "scheduledPodCount", "nodesOccupied"} {
		if strings.Contains(string(body), `"`+field+`"`) {
			t.Fatalf("status write serialized compatibility field %q", field)
		}
	}
}

type staleReadingClient struct {
	client.Client
	reader client.Reader
}

func (c *staleReadingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.reader.Get(ctx, key, obj, opts...)
}

func fullyPopulatedInstanceStatus(idx int32) v1beta1.OMENativeInstanceStatus {
	started := metav1.NewTime(time.Date(2026, time.February, 1, 10, 0, 0, 0, time.UTC))
	progress := metav1.NewTime(started.Add(2 * time.Minute))
	deadline := metav1.NewTime(started.Add(30 * time.Minute))
	transition := metav1.NewTime(started.Add(time.Minute))
	surge := idx + 100
	exitCode := int32(137)
	return v1beta1.OMENativeInstanceStatus{
		Index:             idx,
		Incarnation:       42,
		Phase:             v1beta1.OMENativeInstanceRestarting,
		RunningRevision:   "rev-running",
		TargetRevision:    "rev-target",
		PodCount:          8,
		ReadyPodCount:     7,
		ServingPodCount:   6,
		AvailablePodCount: 5,
		ScheduledPodCount: 8,
		Admitted:          true,
		NodesOccupied:     []string{"node-a", "node-b"},
		Conditions: []metav1.Condition{{
			Type:               "AllPodsReady",
			Status:             metav1.ConditionFalse,
			ObservedGeneration: 17,
			LastTransitionTime: transition,
			Reason:             "PodPending",
			Message:            "one worker is still starting",
		}},
		Operation: &v1beta1.InstanceOperation{
			ID:              fmt.Sprintf("migrate-%d", idx),
			Type:            v1beta1.InstanceOperationMigrate,
			Step:            "WaitReady",
			StartedAt:       started,
			LastProgressAt:  progress,
			Deadline:        deadline,
			RetryCount:      3,
			TargetRevision:  "rev-target",
			Reason:          "node-recovery",
			SurgeIndex:      &surge,
			FromNode:        "node-old",
			HintTargetNodes: []string{"node-new-a", "node-new-b"},
			RequestUUID:     fmt.Sprintf("request-%d", idx),
		},
		ActiveOrdinal: 1,
		LastFailure: &v1beta1.InstanceTermination{
			PodName:       fmt.Sprintf("engine-%d-worker-6", idx),
			ContainerName: "main",
			Reason:        "OOMKilled",
			ExitCode:      &exitCode,
			Message:       "out of memory",
			Time:          transition,
		},
	}
}

func instanceStatusAt(t *testing.T, ir *v1beta1.InferenceReplica, idx int32) v1beta1.OMENativeInstanceStatus {
	t.Helper()
	for _, status := range ir.Status.InstanceStatuses {
		if status.Index == idx {
			return status
		}
	}
	t.Fatalf("InstanceStatus index %d not found", idx)
	return v1beta1.OMENativeInstanceStatus{}
}

func irStatusUpdateMetric(t *testing.T, result string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "ome_isvc_status_update_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricLabelsMatch(metric, map[string]string{"controller": obsmetrics.ControllerIR, "result": result}) {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func metricLabelsMatch(metric *dto.Metric, expected map[string]string) bool {
	if len(metric.GetLabel()) != len(expected) {
		return false
	}
	for _, label := range metric.GetLabel() {
		if expected[label.GetName()] != label.GetValue() {
			return false
		}
	}
	return true
}

// countingReader records every Get so a test can assert which reader a
// conflict-retry closure re-read through.
type countingReader struct {
	client.Reader
	gets int
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets++
	return r.Reader.Get(ctx, key, obj, opts...)
}

// columnarTwin stores the same logical rows as ir in the ColumnarV2
// representation, exactly as a ColumnarV2-target writer would persist them.
func columnarTwin(t *testing.T, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	twin := ir.DeepCopy()
	columns, err := irstatus.EncodeColumns(twin.Status.InstanceStatuses, uint64(len(twin.Status.InstanceStatuses)))
	if err != nil {
		t.Fatalf("encode columns: %v", err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	twin.Status.InstanceStatuses = nil
	twin.Status.InstanceStatusEncoding = &encoding
	twin.Status.InstanceStatusColumns = columns
	return twin
}

// decodeFixtureIR is a two-replica IR with one Ready Instance on a full
// revision name and one Failed Instance carrying a failure record, the mix
// the reader-side decisions branch on.
func decodeFixtureIR() *v1beta1.InferenceReplica {
	ir := baselineIR("llama-engine", "default", 2)
	now := metav1.NewTime(metav1.Now().Truncate(1e9))
	ir.Status.Replicas = 2
	ir.Status.ReadyReplicas = 1
	ir.Status.CurrentRevision = "llama-engine-aaaaaaaa"
	ir.Status.UpdateRevision = "llama-engine-bbbbbbbb"
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-engine-aaaaaaaa", PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1, Admitted: true, ReadySince: &now},
		{Index: 1, Incarnation: 2, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "llama-engine-aaaaaaaa", TargetRevision: "llama-engine-bbbbbbbb", PodCount: 1,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-1", ContainerName: "ome-container", Reason: "Error", Time: now}},
	}
	return ir
}

// readerDecisions collects every decision the InferenceReplica reconciler
// derives from decoded rows without performing an effect.
type readerDecisions struct {
	observed       any
	anyFailed      bool
	ready          metav1.Condition
	stalled        metav1.Condition
	liveRevisions  []string
	stagedAtPartit bool
}

func decisionsFor(t *testing.T, r *Reconciler, key client.ObjectKey) readerDecisions {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), r.cachedReader(), key, ir); err != nil {
		t.Fatalf("GetDecoded: %v", err)
	}
	partition := int32(1)
	ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: &partition}
	ready := computeReadyCondition(&ir.Status, ir.Spec.Replicas, ir.Spec.Lifecycle, ir.Spec.Pacing)
	stalled := computeRolloutStalledCondition(&ir.Status)
	ready.LastTransitionTime, stalled.LastTransitionTime = metav1.Time{}, metav1.Time{}
	live := revision.LiveRevisionNames(ir.Status.CurrentRevision, ir.Status.UpdateRevision, revision.RowRevisions(observedFromIR(ir).InstanceStatuses))
	sort.Strings(live)
	staged, _ := stagedAtPartition(&ir.Status, ir.Spec.Lifecycle, ir.Spec.Pacing)
	return readerDecisions{
		observed:       observedFromIR(ir),
		anyFailed:      hasFailedInstance(ir.Status.InstanceStatuses),
		ready:          ready,
		stalled:        stalled,
		liveRevisions:  live,
		stagedAtPartit: staged,
	}
}

// migrationTestNow is the fixed instant every consume test's fake
// clock reads. Arbitrary but stable so Deadline assertions are exact.
var migrationTestNow = time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)

const migrationTestTimeout = 42 * time.Minute

// withMigrationCapacityConfig wires a fake clientset serving an
// inferenceservice-config ConfigMap whose lifecycle block carries the
// migration capacity caps, so a reconcile-level test admits migrations
// the way a chart-configured deployment does.
func withMigrationCapacityConfig(r *Reconciler) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inferenceservice-config",
			Namespace: "ome",
		},
		Data: map[string]string{
			"lifecycle": `{"audit":{"maxInFlightMigrations":3,"maxMigrationsPerWindow":10,"window":"1h"}}`,
		},
	}
	r.Clientset = kubefake.NewSimpleClientset(cm)
}

// migrationParent builds the parent ISVC ("llama", matching baselineIR's
// ParentRef) carrying the given annotations. withDecoder adds a Decoder
// block so sibling-component routing can be exercised.
func migrationParent(annotations map[string]string, withDecoder bool) *v1beta1.InferenceService {
	parent := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "llama",
			Namespace:   "default",
			UID:         types.UID("llama-isvc-uid"),
			Annotations: annotations,
		},
	}
	if withDecoder {
		parent.Spec.Decoder = &v1beta1.DecoderSpec{}
	}
	return parent
}

// acceptedEntry is the shape the accept pass persists.
func acceptedEntry(uuid string) v1beta1.MigrationStatus {
	return v1beta1.MigrationStatus{
		RequestUUID:    uuid,
		Trigger:        v1beta1.MigrationTriggerManual,
		Phase:          v1beta1.MigrationPhaseAccepted,
		SourceInstance: 0,
		FromNode:       "node-a",
		Reason:         "maintenance",
		StartedAt:      metav1.NewTime(migrationTestNow),
		Deadline:       metav1.NewTime(migrationTestNow.Add(migrationTestTimeout)),
	}
}

// testScheme returns a k8sruntime.Scheme with the types the IR reconciler
// exercises registered: v1beta1 (with status subresource for IR),
// corev1 (Pods, EndpointSlices), appsv1 (ControllerRevisions),
// discoveryv1 (EndpointSlices), and schedulingv1alpha1 (PodGroups).
func testScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	s := k8sruntime.NewScheme()
	if err := v1beta1.AddToScheme(s); err != nil {
		t.Fatalf("v1beta1.AddToScheme: %v", err)
	}
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("corev1.AddToScheme: %v", err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatalf("appsv1.AddToScheme: %v", err)
	}
	if err := discoveryv1.AddToScheme(s); err != nil {
		t.Fatalf("discoveryv1.AddToScheme: %v", err)
	}
	if err := schedulingv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("schedulingv1alpha1.AddToScheme: %v", err)
	}
	return s
}

// baselineIR returns a controller-write-stamped, single-pod
// InferenceReplica matching the shape the ISVC controller will project.
// Single Runner named "default" with size 1, one container, no
// lifecycle defaults (workload.BuildPlan applies them).
func baselineIR(name, namespace string, replicas int32) *v1beta1.InferenceReplica {
	r := replicas
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       types.UID(name + "-uid"),
			Annotations: map[string]string{
				constants.InferenceReplicaControllerWriteAnnotationKey: constants.InferenceReplicaControllerWriteAnnotationVal,
			},
			Generation: 1,
			// Controller-owner = parent ISVC. The IR reconciler reads
			// this to derive scopeUID for revision partitioning (parent
			// ISVC UID). The projector stamps the live ISVC; here we
			// stamp a synthetic UID matching the well-known parent name.
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceService",
				Name:       "llama",
				UID:        types.UID("llama-isvc-uid"),
				Controller: ptr.To(true),
			}},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{
				Name: "llama",
			},
			Component: v1beta1.EngineComponent,
			Replicas:  &r,
			Runners: []v1beta1.Runner{
				{
					Name: v1beta1.RunnerNameDefault,
					Size: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
						},
					},
				},
			},
		},
	}
}

// newReconciler builds a fake-client-backed Reconciler with the IR
// status subresource wired and a fresh Expectations cache so per-test
// create attempts aren't blocked by entries from a previous test.
const testScaleDownRequeueInterval = 37 * time.Second

func newReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithIndex(&schedulingv1alpha1.PodGroup{}, workloadgang.PodGroupControllerUIDIndexField, workloadgang.PodGroupControllerUIDIndexExtractor).
		WithIndex(&v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor).
		WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }).
		WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor).
		Build()
	return &Reconciler{
		Client:                   c,
		APIReader:                c,
		Log:                      logf.Log.WithName("test"),
		InstanceStatusTarget:     irstatus.EncodingDenseV1,
		Expectations:             workloadtypes.NewExpectations(),
		ScaleDownRequeueInterval: testScaleDownRequeueInterval,
	}, c
}

// clockedReconciler is newReconciler with the reconciler's clock standing
// at publicationClock, so a test can tell a time read from the pass's clock
// from one read from the wall clock.
func clockedReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	r, c := newReconciler(t, objs...)
	r.Clock = clocktesting.NewFakeClock(publicationClock)
	return r, c
}

// expectTransitionAtThePassClock fails unless conditions carry a condition
// of type condType that transitioned at publicationClock, the clock a
// clockedReconciler's pass reads.
func expectTransitionAtThePassClock(t *testing.T, conditions []metav1.Condition, condType string) {
	t.Helper()
	cond := apimeta.FindStatusCondition(conditions, condType)
	if cond == nil {
		t.Fatalf("no %s condition was written: %+v", condType, conditions)
	}
	if !cond.LastTransitionTime.Time.Equal(publicationClock) {
		t.Errorf("condition %s transitioned at %s, want the pass's clock %s", condType, cond.LastTransitionTime.Time, publicationClock)
	}
}

type podListFailingReader struct {
	client.Reader
}

func (r podListFailingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return errors.New("injected live pod list failure")
	}
	return r.Reader.List(ctx, list, opts...)
}

// podForIR builds a fake pod matching what workload/ops/render would
// produce for a given (IR, instance, runner, ordinal) tuple. The
// label set mirrors render.go's podLabels(); the pod's
// ContainersReady + ome.io/serving conditions are toggled by the
// (ready, serving) booleans.
//
// Owner ref points at the IR (Kind=InferenceReplica) so the
// expectation cache + workload-side query.ListOMENativePods see this
// as a real workload pod, not a foreign one.
func podForIR(ir *v1beta1.InferenceReplica, instanceIdx int32, runnerName string, ordinal int32, ready, serving bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), instanceIdx, runnerName, ordinal),
			Namespace: ir.Namespace,
			UID:       types.UID(fmt.Sprintf("%s-%d-%s-%d-uid", ir.Name, instanceIdx, runnerName, ordinal)),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ir.NamePrefix(),
				constants.OMEComponentLabel:           string(ir.Spec.Component),
				query.LabelInstanceIdx:                intToLabel(int64(instanceIdx)),
				query.LabelInstanceIncarnation:        "1",
				query.LabelRunner:                     runnerName,
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelPodOrdinal:                 intToLabel(int64(ordinal)),
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1beta1.SchemeGroupVersion.String(),
				Kind:       "InferenceReplica",
				Name:       ir.Name,
				UID:        ir.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ome-container", Image: "sgl:1.0"}},
		},
	}
	now := metav1.Now()
	if ready {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.ContainersReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
		})
	}
	if serving {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               query.ServingConditionType,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
		})
	}
	if ready && serving {
		// The kubelet folds a satisfied gate into the pod's Ready condition.
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: now,
		})
	}
	return pod
}

// sliceForIRPod constructs an EndpointSlice carrying one endpoint for
// pod against the IR's per-Component headless Service. Used by status
// tests that need AvailableReplicas to mirror ReadyReplicas — the
// aggregator reads availability off the EndpointSlice, so without a
// slice every pod is invisible to the availability counter regardless
// of ContainersReady.
//
// Returns a slice with Endpoints[0].Conditions.Ready set to ready.
// AddressType=IPv4 + a fixed bogus address keep the fake-client
// validation happy; the controller's availability counter only reads
// TargetRef.Name + Ready, not the IP.
func sliceForIRPod(ir *v1beta1.InferenceReplica, pod *corev1.Pod, ready bool) *discoveryv1.EndpointSlice {
	serviceName := query.HeadlessServiceName(ir.Spec.ParentRef.Name, v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.Name + "-slice",
			Namespace: ir.Namespace,
			Labels:    map[string]string{discoveryv1.LabelServiceName: serviceName},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr.To(ready),
				},
				TargetRef: &corev1.ObjectReference{
					Kind:      "Pod",
					Namespace: pod.Namespace,
					Name:      pod.Name,
				},
			},
		},
	}
}

// intToLabel formats a non-negative int64 as the label-safe ASCII
// string the workload-side pod label helpers produce.
func intToLabel(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}

// newReconcilerWithGrace returns a reconciler with a fake clientset that
// supplies the given stuck-pod grace period, so fast-escalation tests work
// without wiring a real config cache.
func newReconcilerWithGrace(t *testing.T, grace time.Duration, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	r, c := newReconciler(t, objs...)

	// Wire a fake clientset + config cache that resolves the grace. The
	// readiness window rides along: it has no in-code default, so a fixture
	// that expects operation deadlines must supply one as a deployment does.
	lifecycleCfg := fmt.Sprintf(`{"stuckPodGracePeriod":"%s","instanceReadyTimeout":"30m"}`, grace.String())
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inferenceservice-config",
			Namespace: "ome",
		},
		Data: map[string]string{
			"lifecycle": lifecycleCfg,
		},
	}
	fakeCS := kubefake.NewSimpleClientset(cm)
	r.Clientset = fakeCS
	r.ConfigCache = controllerconfig.NewConfigCache(0) // zero TTL = always refetch

	return r, c
}

// targetRevisionNameFor returns the ControllerRevision name the reconciler
// derives from ir.Spec, by running one pass over a scratch copy that owns
// no pods. Pod fixtures use it to carry the revision-hash label the
// renderer stamps on every pod the engine writes.
func targetRevisionNameFor(t *testing.T, ir *v1beta1.InferenceReplica) string {
	t.Helper()
	scratch := ir.DeepCopy()
	r, c := newReconciler(t, scratch)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: scratch.Name, Namespace: scratch.Namespace},
	}); err != nil {
		t.Fatalf("scratch reconcile to materialize the target revision: %v", err)
	}
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: scratch.Name, Namespace: scratch.Namespace}, got); err != nil {
		t.Fatalf("read back the scratch IR: %v", err)
	}
	if got.Status.UpdateRevision == "" {
		t.Fatalf("scratch reconcile did not record an UpdateRevision")
	}
	return got.Status.UpdateRevision
}

// testRevisionRetention is the retention cap the tests configure —
// via the fake operator ConfigMap (config-default path) or the IR spec
// (annotation-projection path). The binary itself carries no default.
const testRevisionRetention = 10

// seedControllerRevision builds a ControllerRevision carrying the IR's
// revision Key label set and a monotonic .Revision number, named like a
// real CR (`<parent>-<component>-<suffix>`). Seeded directly into the
// fake client so the retention sweep has history to trim. Data is left
// empty — retention keys only on name + .Revision + the live-name union,
// never on the payload.
func seedControllerRevision(ir *v1beta1.InferenceReplica, suffix string, rev int64) *appsv1.ControllerRevision {
	key := irRevisionKey(ir)
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      revision.Name(key, suffix),
			Namespace: ir.Namespace,
			Labels:    revision.Labels(key),
		},
		Revision: rev,
	}
}

// listRevisionNames returns the surviving CR names in the IR's namespace
// for assertion readability.
func listRevisionNames(t *testing.T, c client.Client, namespace string) map[string]struct{} {
	t.Helper()
	list := &appsv1.ControllerRevisionList{}
	if err := c.List(context.Background(), list, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list ControllerRevisions: %v", err)
	}
	out := make(map[string]struct{}, len(list.Items))
	for _, cr := range list.Items {
		out[cr.Name] = struct{}{}
	}
	return out
}

// mt returns a whole-second, local-zone metav1.Time so values compare
// DeepEqual across the fake client's serialization round-trip (metav1
// truncates sub-second precision and unmarshals into the local zone).
func mt(hour, min int) *metav1.Time {
	t := metav1.NewTime(time.Date(2026, 7, 22, hour, min, 0, 0, time.UTC).Local())
	return &t
}

const (
	selectionFixtureRevision      = "example-engine-2f32f6fe"
	selectionFixtureOtherRevision = "example-engine-9b1c0d2e"
)

var selectionFixtureTime = metav1.NewTime(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC))

// uniformFixtureRows mirrors the codec package's steady-state fixture: every
// row Ready on one revision at incarnation 1 with single-pod counts and
// admission.
func uniformFixtureRows(n int) []v1beta1.OMENativeInstanceStatus {
	rows := make([]v1beta1.OMENativeInstanceStatus, n)
	for i := range rows {
		rows[i] = v1beta1.OMENativeInstanceStatus{
			Index:             int32(i),
			Incarnation:       1,
			Phase:             v1beta1.OMENativeInstanceReady,
			RunningRevision:   selectionFixtureRevision,
			PodCount:          1,
			ServingPodCount:   1,
			AvailablePodCount: 1,
			Admitted:          true,
		}
	}
	return rows
}

// fixtureIRWithRows is a baseline IR whose status carries rows.
func fixtureIRWithRows(name string, rows []v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
	ir := baselineIR(name, "default", int32(len(rows)))
	ir.Status.Replicas = int32(len(rows))
	ir.Status.CurrentRevision = selectionFixtureRevision
	ir.Status.UpdateRevision = selectionFixtureRevision
	ir.Status.InstanceStatuses = rows
	return ir
}

func writeLabels(encoding, result string) map[string]string {
	return map[string]string{"encoding": encoding, "result": result}
}

// storedEncoding reads the raw stored object and classifies its representation.
func storedEncoding(t *testing.T, c client.Client, key client.ObjectKey) (*v1beta1.InferenceReplica, irstatus.Encoding) {
	t.Helper()
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, stored); err != nil {
		t.Fatalf("get stored IR: %v", err)
	}
	encoding, err := irstatus.ObservedEncoding(&stored.Status)
	if err != nil {
		t.Fatalf("stored object does not carry exactly one representation: %v", err)
	}
	return stored, encoding
}

func listPods(t *testing.T, c client.Client, namespace string) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// newColumnarReconciler is newReconciler under the ColumnarV2 target with the
// package's test row bound.
func newColumnarReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.Client) {
	t.Helper()
	r, c := newReconciler(t, objs...)
	r.InstanceStatusTarget = irstatus.EncodingColumnarV2
	r.InstanceStatusDecoder = irstatus.NewDecoder(testColumnarBound)
	return r, c
}

// capturingRecorder records every event with the object it was attached to.
type capturingRecorder struct {
	events []capturedEvent
}

type capturedEvent struct {
	object  k8sruntime.Object
	kind    string
	reason  string
	message string
}

func (r *capturingRecorder) Event(object k8sruntime.Object, eventtype, reason, message string) {
	r.events = append(r.events, capturedEvent{object: object, kind: eventtype, reason: reason, message: message})
}

func (r *capturingRecorder) Eventf(object k8sruntime.Object, eventtype, reason, messageFmt string, args ...interface{}) {
	r.Event(object, eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

func (r *capturingRecorder) AnnotatedEventf(object k8sruntime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...interface{}) {
	r.Eventf(object, eventtype, reason, messageFmt, args...)
}

// irStatusMetric reads one sample of a write-boundary metric from the
// controller-runtime registry; zero when the series does not exist. For a
// histogram it reads the number of observations.
func irStatusMetric(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if !metricLabelsMatch(metric, labels) {
				continue
			}
			if metric.Counter != nil {
				return metric.Counter.GetValue()
			}
			if metric.Gauge != nil {
				return metric.Gauge.GetValue()
			}
			if metric.Histogram != nil {
				return float64(metric.Histogram.GetSampleCount())
			}
		}
	}
	return 0
}

func writeResultLabels(result string) map[string]string {
	return map[string]string{"encoding": obsmetrics.IRStatusEncodingDenseV1, "result": result}
}

// testStatusWriter is the persistence boundary over a bare fake client under
// the DenseV1 target: no row bound (every object under test is DenseV1) and
// no recorder.
func testStatusWriter(c client.Client) statusWriter {
	return statusWriter{Client: c, target: irstatus.EncodingDenseV1}
}

// columnarStatusWriter is the persistence boundary under the ColumnarV2
// target with a row bound large enough for every fixture in this package.
func columnarStatusWriter(c client.Client) statusWriter {
	return statusWriter{Client: c, decoder: irstatus.NewDecoder(testColumnarBound), target: irstatus.EncodingColumnarV2}
}

// testColumnarBound is the ColumnarV2 decode bound the ColumnarV2-target
// fixtures in this package run under; it exceeds the largest fixture row
// count so the bound never decides a selection here.
const testColumnarBound = 8192

// withLifecycleConfig wires a fake clientset + zero-TTL config cache
// serving the given lifecycle JSON so the teardown/force-delete config
// resolvers see it.
func withLifecycleConfig(r *Reconciler, lifecycleJSON string) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data:       map[string]string{"lifecycle": lifecycleJSON},
	}
	r.Clientset = kubefake.NewSimpleClientset(cm)
	r.ConfigCache = controllerconfig.NewConfigCache(0)
}

// drainEvents empties a FakeRecorder's channel.
func drainEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func eventsContaining(events []string, substr string) []string {
	var out []string
	for _, e := range events {
		if strings.Contains(e, substr) {
			out = append(out, e)
		}
	}
	return out
}

type teardownListReader struct {
	client.Reader
	podLists      int
	podGroupLists int
	podError      error
	podGroupError error
}

func (r *teardownListReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch list.(type) {
	case *corev1.PodList:
		r.podLists++
		if r.podError != nil {
			return r.podError
		}
	case *schedulingv1alpha1.PodGroupList:
		r.podGroupLists++
		if r.podGroupError != nil {
			return r.podGroupError
		}
	}
	return r.Reader.List(ctx, list, opts...)
}

func ownedPodGroupForIR(ir *v1beta1.InferenceReplica, name string, index int32) *schedulingv1alpha1.PodGroup {
	return &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Name:      name,
		Namespace: ir.Namespace,
		Labels: map[string]string{
			query.LabelInstanceIdx: intToLabel(int64(index)),
		},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(
			ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
	}}
}

func scaleDownGaugeSeriesExists(t *testing.T, metricName, namespace, isvc, component string) bool {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gather controller metrics: %v", err)
	}
	want := map[string]string{"namespace": namespace, "isvc": isvc, "component": component}
	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}
		for _, metric := range family.Metric {
			if len(metric.Label) != len(want) {
				continue
			}
			matches := true
			for _, label := range metric.Label {
				if want[label.GetName()] != label.GetValue() {
					matches = false
					break
				}
			}
			if matches {
				return true
			}
		}
	}
	return false
}

func assertScaleDownGaugeSeries(t *testing.T, want bool, namespace, isvc, component string) {
	t.Helper()
	for _, name := range []string{
		"ome_omenative_scale_down_active_pods",
		"ome_omenative_scale_down_deferred_instances",
	} {
		if got := scaleDownGaugeSeriesExists(t, name, namespace, isvc, component); got != want {
			t.Errorf("metric %s series existence: got %t want %t", name, got, want)
		}
	}
}

// ledgerCMForOwner materializes a migration audit ConfigMap for the
// named ledger owner, the shape audit.PersistLedgerForOwner writes.
func ledgerCMForOwner(t *testing.T, ownerName, namespace string, ledger *audit.Ledger) *corev1.ConfigMap {
	t.Helper()
	raw, err := json.Marshal(ledger)
	if err != nil {
		t.Fatalf("marshal ledger: %v", err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ownerName + audit.ConfigMapNameSuffix, Namespace: namespace},
		Data:       map[string]string{audit.LedgerKey: string(raw)},
	}
}

// TPU slice provisioning fixtures. sliceTestConfig provisions "tpu-a"
// slices on pools whose nodes carry the provision-only label, and each pod
// of optedInIR fills one 2x2x1 slice.
const (
	sliceKeyAccelerator = "example.com/accelerator"
	sliceKeyTopology    = "example.com/topology"
	sliceKeySlice       = "example.com/slice"
	sliceKeyProvision   = "example.com/provisioning"
	sliceValueProvision = "on-demand"
	sliceChipResource   = "example.com/chip"
	sliceOwnerKindLabel = "example.com/owner-kind"
	sliceStateReady     = "ACTIVE"
)

func sliceTestConfig() *controllerconfig.TPUSliceProvisioningConfig {
	return &controllerconfig.TPUSliceProvisioningConfig{
		ChipResource: sliceChipResource,
		NodeLabels: controllerconfig.TPUSliceNodeLabels{
			Accelerator: sliceKeyAccelerator,
			Topology:    sliceKeyTopology,
			Slice:       sliceKeySlice,
		},
		ProvisionOnly: controllerconfig.TPUSliceLabel{Key: sliceKeyProvision, Value: sliceValueProvision},
		Accelerators: map[string]controllerconfig.TPUSliceAccelerator{
			"tpu-a": {SliceType: "type-a", ChipsPerHost: 4, Topologies: []string{"2x2x1", "2x2x2"}},
		},
		Slice: controllerconfig.TPUSliceObject{
			OwnerKindLabel: sliceOwnerKindLabel,
			OwnerNameLabel: "example.com/owner-name",
			ReadyStates:    []string{sliceStateReady},
		},
	}
}

// newSliceReconciler is newReconciler with TPU slice provisioning
// configured, the Slice CRD installed and a provision-only "tpu-a" node.
// The client assigns UIDs on create, as the API server does: a slice is
// released under a UID precondition.
func newSliceReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.WithWatch) {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-node", Labels: map[string]string{
		sliceKeyAccelerator: "tpu-a",
		sliceKeyProvision:   sliceValueProvision,
	}}}
	r, base := newReconciler(t, append([]client.Object{node}, objs...)...)
	c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID(uuid.NewUUID())
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	r.Client, r.APIReader, r.sliceReader = c, c, c
	r.TPUSliceProvisioning = sliceTestConfig()
	return r, c
}

// optedInIR is baselineIR opted in to TPU slice provisioning, with pods
// that each fill one 2x2x1 "tpu-a" slice.
func optedInIR(name, namespace string, replicas int32) *v1beta1.InferenceReplica {
	ir := baselineIR(name, namespace, replicas)
	template := &ir.Spec.Runners[0].Template
	template.Annotations = map[string]string{constants.TPUSliceProvisioningAnnotationKey: "true"}
	template.Spec.NodeSelector = map[string]string{sliceKeyAccelerator: "tpu-a", sliceKeyTopology: "2x2x1"}
	template.Spec.Containers[0].Resources.Limits = corev1.ResourceList{sliceChipResource: resource.MustParse("4")}
	return ir
}

// seedSlice creates the slice ir's provisioner places slot's pods on, and
// returns its name. state is the state the slice reports; empty reports
// none yet.
func seedSlice(t *testing.T, r *Reconciler, c client.Client, ir *v1beta1.InferenceReplica, slot sliceprovision.Slot, state string) string {
	t.Helper()
	p, err := r.sliceProvisioner(ir)
	if err != nil || p == nil {
		t.Fatalf("sliceProvisioner = %v, %v", p, err)
	}
	topology, err := tpuslice.ParseTopology("2x2x1")
	if err != nil {
		t.Fatalf("ParseTopology: %v", err)
	}
	placement, err := p.Ensure(context.Background(), sliceprovision.Demand{
		Shape:     tpuslice.Shape{Accelerator: "tpu-a", Topology: topology},
		SliceType: "type-a",
	}, slot)
	if err != nil {
		t.Fatalf("Ensure(%+v): %v", slot, err)
	}
	if state != "" {
		setSliceState(t, c, placement.Slice.Name, state)
	}
	return placement.Slice.Name
}

// setSliceState reports state as the slice's Ready condition reason, as
// the slice's provider does.
func setSliceState(t *testing.T, c client.Client, name, state string) {
	t.Helper()
	u := getSlice(t, c, name)
	if u == nil {
		t.Fatalf("slice %s not found", name)
	}
	u.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True", "reason": state},
		},
	}
	if err := c.Update(context.Background(), u); err != nil {
		t.Fatalf("update slice %s: %v", name, err)
	}
}

// setSlicePartitions assigns the slice the partitions ids, as the provider's
// scheduler does.
func setSlicePartitions(t *testing.T, c client.Client, name string, ids ...string) {
	t.Helper()
	u := getSlice(t, c, name)
	if u == nil {
		t.Fatalf("slice %s not found", name)
	}
	if err := unstructured.SetNestedStringSlice(u.Object, ids, "spec", "partitionIds"); err != nil {
		t.Fatalf("set the partitions of slice %s: %v", name, err)
	}
	if err := c.Update(context.Background(), u); err != nil {
		t.Fatalf("update slice %s: %v", name, err)
	}
}

// getSlice returns the named slice, or nil when there is none.
func getSlice(t *testing.T, c client.Client, name string) *unstructured.Unstructured {
	t.Helper()
	u := gke.NewObject()
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		t.Fatalf("get slice %s: %v", name, err)
	}
	return u
}

// sliceNames returns the names of every slice.
func sliceNames(t *testing.T, c client.Client) []string {
	t.Helper()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gke.GroupVersion.WithKind(gke.Kind + "List"))
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list slices: %v", err)
	}
	names := make([]string, 0, len(list.Items))
	for _, u := range list.Items {
		names = append(names, u.GetName())
	}
	sort.Strings(names)
	return names
}

// passListOf is the pass's cached list of the Component's pods holding
// pods, as the list stands once the first reader of the pass took it,
// and the slice it hands every reader.
func passListOf(tb testing.TB, c client.Client, pods []*corev1.Pod) (*workloadtypes.CachedPodList, []*corev1.Pod) {
	tb.Helper()
	list := workloadtypes.NewCachedPodList(c)
	taken, err := list.Pods(context.Background(), func(context.Context) ([]*corev1.Pod, error) { return pods, nil })
	if err != nil {
		tb.Fatalf("take the pass's list: %v", err)
	}
	return list, taken
}

// Replica publication tests share the pod list, routes and stored status.

// publicationShape is one replica the publication runs over: Instances of
// one pod each, at rest, every row carrying its own readySince as a
// reference replica stores them.
type publicationShape struct {
	name      string
	instances int
}

// publicationClock is the moment every publication of the fixtures runs
// at.
var publicationClock = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

const (
	// publicationNodes is how many nodes the pods spread over.
	publicationNodes = 64
	// publicationEndpointsPerSlice is the endpoint controller's slice size.
	publicationEndpointsPerSlice = 100
	// publicationColumnBound is the row bound the operator configures for
	// the column form of the status.
	publicationColumnBound = 20000
)

// publicationFixture is one replica at rest behind the fake apiserver, with
// the pass that publishes its status and the counts of the pod lists and
// the writes the publication makes.
type publicationFixture struct {
	pass     *replicaPass
	podLists *fakeclient.Calls
	writes   *fakeclient.Calls
}

// publicationReplica is the replica of the shape as the pass's copy holds
// it: every row Ready on the revision with its own readySince, the counters
// at the Instance count.
func publicationReplica(shape publicationShape) *v1beta1.InferenceReplica {
	ir := baselineIR("llama-engine", "default", int32(shape.instances))
	ir.Status = *irstatustest.LogicalStatus(irstatustest.ReadySinceRows(shape.instances))
	count := int32(shape.instances)
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = count, count, count
	ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = count, count
	ir.Status.UpdateRevision = irstatustest.Revision
	return ir
}

// publicationPods are the replica's pods: one serving pod per Instance on
// the replica's revision, Running on one of the nodes with an address.
func publicationPods(ir *v1beta1.InferenceReplica, instances int) []*corev1.Pod {
	hash := query.RevisionFromName(irstatustest.Revision).Hash()
	pods := make([]*corev1.Pod, 0, instances)
	for i := 0; i < instances; i++ {
		pod := podForIR(ir, int32(i), string(v1beta1.RunnerNameDefault), 0, true, true)
		pod.Labels[query.LabelRevisionHash] = hash
		pod.Spec.NodeName = fmt.Sprintf("node-%d", i%publicationNodes)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = fmt.Sprintf("10.%d.%d.%d", i/65536%256, i/256%256, i%256)
		pods = append(pods, pod)
	}
	return pods
}

// buildPublicationFixture stores the replica in the column form production
// writes beside its pods, their endpoint slices and the nodes, and builds
// the pass over the copy decoded from the cache as Reconcile reads it. The
// reconciler's clock stands still, so two fixtures over the same pods
// publish the same times.
func buildPublicationFixture(tb testing.TB, name string, ir *v1beta1.InferenceReplica, pods []*corev1.Pod) *publicationFixture {
	tb.Helper()
	selection, err := irstatus.SelectCandidate(ir.Status.DeepCopy(), publicationColumnBound)
	if err != nil || selection.Selected != irstatus.EncodingColumnarV2 {
		tb.Fatalf("%s: SelectCandidate() = %+v, %v; the column form must be selected", name, selection, err)
	}
	stored := ir.DeepCopy()
	stored.Status = *selection.SelectedCandidate().Status

	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	objects := []client.Object{stored}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	objects = append(objects, publicationEndpointSlices(ir, component, pods)...)
	for i := 0; i < publicationNodes; i++ {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}})
	}

	podLists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	writes := fakeclient.CountingWrites()
	cache := fakeclient.New(tb,
		fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		podLists, writes)

	decoder := irstatus.NewDecoder(publicationColumnBound)
	reconciler := &Reconciler{
		Client:                cache,
		APIReader:             cache,
		Log:                   logf.Log.WithName("publication"),
		Recorder:              record.NewFakeRecorder(16),
		Expectations:          workloadtypes.NewExpectations(),
		Clock:                 clocktesting.NewFakeClock(publicationClock),
		InstanceStatusDecoder: decoder,
		InstanceStatusTarget:  irstatus.EncodingColumnarV2,
	}
	passCopy := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(cache, decoder), client.ObjectKeyFromObject(stored), passCopy); err != nil {
		tb.Fatalf("%s: decode the pass's copy: %v", name, err)
	}
	return &publicationFixture{
		pass: &replicaPass{
			reconciler:           reconciler,
			ir:                   passCopy,
			log:                  reconciler.Log,
			priorCurrentRevision: passCopy.Status.CurrentRevision,
			specTarget:           &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: irstatustest.Revision, Namespace: ir.Namespace}},
			plan:                 publicationPlan(component, len(pods)),
			instancesAtStart:     instanceIndices(passCopy.Status.InstanceStatuses),
		},
		podLists: podLists,
		writes:   writes,
	}
}

// takeThePassList takes the Component's pods from the cache as the
// engine takes them in a pass, so the publication that follows is one of a
// pass that listed the pods and wrote none since.
func (f *publicationFixture) takeThePassList(tb testing.TB) {
	tb.Helper()
	f.pass.cachedPods = workloadtypes.NewCachedPodList(f.pass.reconciler.Client)
	if _, err := f.pass.cachedPods.Pods(context.Background(), componentPodLister(f.pass.reconciler.Client, f.pass.ir)); err != nil {
		tb.Fatalf("the engine's list: %v", err)
	}
}

// storedStatus reads the replica's status as the apiserver stores it.
func (f *publicationFixture) storedStatus(tb testing.TB) v1beta1.InferenceReplicaStatus {
	tb.Helper()
	stored := &v1beta1.InferenceReplica{}
	if err := f.pass.reconciler.Client.Get(context.Background(), client.ObjectKeyFromObject(f.pass.ir), stored); err != nil {
		tb.Fatalf("read the stored replica: %v", err)
	}
	return stored.Status
}

// publicationPlan is the plan of a Component of single-pod Instances, every
// Instance on its first attempt.
func publicationPlan(component workloadtypes.ComponentType, instances int) workloadtypes.ComponentPlan {
	plan := workloadtypes.ComponentPlan{
		Component: component,
		Replicas:  int32(instances),
		Instances: make([]workloadtypes.InstancePlan, instances),
	}
	for i := range plan.Instances {
		plan.Instances[i] = workloadtypes.InstancePlan{
			Index: int32(i), Incarnation: 1,
			Runners: []workloadtypes.RunnerPlan{{Name: string(v1beta1.RunnerNameDefault), Size: 1}},
		}
	}
	return plan
}

// publicationEndpointSlices are the headless Service's slices over pods,
// every pod a Ready endpoint, at the endpoint controller's slice size.
func publicationEndpointSlices(ir *v1beta1.InferenceReplica, component workloadtypes.ComponentType, pods []*corev1.Pod) []client.Object {
	serviceName := query.HeadlessServiceName(ir.NamePrefix(), component)
	var slices []client.Object
	for start := 0; start < len(pods); start += publicationEndpointsPerSlice {
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s-%d", serviceName, start/publicationEndpointsPerSlice),
				Namespace: ir.Namespace,
				Labels:    map[string]string{discoveryv1.LabelServiceName: serviceName},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
		}
		for _, pod := range pods[start:min(start+publicationEndpointsPerSlice, len(pods))] {
			slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
				Addresses:  []string{pod.Status.PodIP},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name},
			})
		}
		slices = append(slices, slice)
	}
	return slices
}

// publish runs one publication of the pass: the promotion and the status
// write, over one list of the Component's pods.
func (f *publicationFixture) publish(tb testing.TB) {
	tb.Helper()
	if _, err := f.pass.publishStatus(context.Background(), ctrl.Result{}, nil); err != nil {
		tb.Fatalf("publishStatus: %v", err)
	}
}

// publishCounting runs one publication and returns the pod lists and the
// writes it made.
func (f *publicationFixture) publishCounting(tb testing.TB) (lists, writes int) {
	tb.Helper()
	listsBefore, writesBefore := f.podLists.Count(), f.writes.Count()
	f.publish(tb)
	return f.podLists.Count() - listsBefore, f.writes.Count() - writesBefore
}

// settle runs publications until one writes nothing: the first ones write
// what the fixture leaves to the controller.
func (f *publicationFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		if _, writes := f.publishCounting(tb); writes == 0 {
			return
		}
	}
	tb.Fatalf("the replica did not come to rest in 8 publications")
}

// decodedRows reads the replica's rows as the apiserver stores them, decoded
// from the column form.
func (f *publicationFixture) decodedRows(tb testing.TB) []v1beta1.OMENativeInstanceStatus {
	tb.Helper()
	stored := &v1beta1.InferenceReplica{}
	reads := irstatus.NewReader(f.pass.reconciler.APIReader, f.pass.reconciler.InstanceStatusDecoder)
	if _, err := irstatus.GetDecoded(context.Background(), reads, client.ObjectKeyFromObject(f.pass.ir), stored); err != nil {
		tb.Fatalf("decode the stored replica: %v", err)
	}
	return stored.Status.InstanceStatuses
}

// Promotion tests set the pod revision and repair state.

// labelRevision relabels pod with the revision named.
func labelRevision(pod *corev1.Pod, revision string) {
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
}

// rowRepairing puts the row at index under a repair in flight: Restarting
// with its Restart operation at the drain step, on the revision it runs. A
// row that is not Ready keeps the rows from deciding the roll on their own.
func rowRepairing(index int) func(*v1beta1.InferenceReplicaStatus) {
	return func(st *v1beta1.InferenceReplicaStatus) {
		row := &st.InstanceStatuses[index]
		row.Phase = v1beta1.OMENativeInstanceRestarting
		row.Operation = &v1beta1.InstanceOperation{
			ID: "restart-1", Type: v1beta1.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain,
			StartedAt: metav1.NewTime(publicationClock), LastProgressAt: metav1.NewTime(publicationClock),
		}
	}
}

// Publication tests read stored status and check its counters.

// probeShape is a replica of four single-pod Instances, small enough to
// read every count by hand.
var probeShape = statusPublicationShape{name: "probe", instances: 4, pods: 1}

// stored reads the replica from the store and decodes it, as a live read
// does.
func (f *statusPublicationFixture) stored(tb testing.TB) *v1beta1.InferenceReplica {
	tb.Helper()
	live := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(f.apiserver, f.reconciler.InstanceStatusDecoder), f.key, live); err != nil {
		tb.Fatalf("read the stored replica: %v", err)
	}
	return live
}

// storeStatus writes a change to the stored replica's status through the
// controller's own writer, as a pass this pass's copy has not seen did.
func (f *statusPublicationFixture) storeStatus(tb testing.TB, change func(*v1beta1.InferenceReplicaStatus)) {
	tb.Helper()
	live := &v1beta1.InferenceReplica{}
	source, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(f.apiserver, f.reconciler.InstanceStatusDecoder), f.key, live)
	if err != nil {
		tb.Fatalf("read the stored replica: %v", err)
	}
	change(&live.Status)
	if err := updateInferenceReplicaStatus(context.Background(), f.reconciler.statusWriter(), live, source); err != nil {
		tb.Fatalf("write the stored replica: %v", err)
	}
}

// expectCounts fails unless the last status write made the live reads and
// the writes given.
func expectCounts(tb testing.TB, step string, gotReads, wantReads, gotWrites, wantWrites int) {
	tb.Helper()
	if gotReads != wantReads || gotWrites != wantWrites {
		tb.Errorf("%s: live reads=%d writes=%d, want %d and %d", step, gotReads, gotWrites, wantReads, wantWrites)
	}
}

// Status publication tests build and measure replicas of different sizes.

// statusPublicationShape is one replica the status write runs over: its
// Instances, and the pods of each, one or a leader with seven workers.
type statusPublicationShape struct {
	name      string
	instances int
	pods      int
}

// statusPublicationShapes are the budget's shapes: the largest reference
// replica at 4,000 Instances, a quarter of it, and 160 gangs of eight.
func statusPublicationShapes() []statusPublicationShape {
	return []statusPublicationShape{
		{name: "readySince/1000", instances: 1000, pods: 1},
		{name: "readySince/4000", instances: 4000, pods: 1},
		{name: "gang/160x8", instances: 160, pods: 8},
	}
}

// statusPublicationFixture is one replica at rest behind the fake
// apiserver, the pass's copy decoded from it as a pass decodes its entry
// read, the Component's pods as the pass lists them, and the counts of the
// replica's live reads and the writes the status write makes.
type statusPublicationFixture struct {
	reconciler *Reconciler
	key        client.ObjectKey
	passCopy   *v1beta1.InferenceReplica
	pods       []*corev1.Pod
	// list is the pass's cached list holding pods, the one the status
	// write reads.
	list             *workloadtypes.CachedPodList
	plan             workloadtypes.ComponentPlan
	target           *appsv1.ControllerRevision
	instancesAtStart []int32
	apiserver        client.Client
	replicaReads     *fakeclient.Calls
	writes           *fakeclient.Calls
}

// slicesFromMemory answers every EndpointSlice list from a list held in
// memory, the way the informer cache answers the availability reading, so
// the fake apiserver's JSON round trip over the slices is not in the count;
// every other call reaches the client.
type slicesFromMemory struct {
	client.Client
	slices []discoveryv1.EndpointSlice
}

func (c *slicesFromMemory) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	slices, ok := list.(*discoveryv1.EndpointSliceList)
	if !ok {
		return c.Client.List(ctx, list, opts...)
	}
	slices.Items = c.slices
	return nil
}

// everyNodePresent is the pass's Node reading over a cluster that has lost
// no Node under the pods.
type everyNodePresent struct{}

func (everyNodePresent) NodeExists(context.Context, string) (bool, error) { return true, nil }

// newStatusPublicationFixture stores the replica in the column form
// the manager writes, every Instance Ready on the spec revision with every
// pod serving and a Ready endpoint, and decodes the pass's copy from the
// store. The status write is run until one writes nothing, so the measured
// one is the steady one.
func newStatusPublicationFixture(tb testing.TB, shape statusPublicationShape) *statusPublicationFixture {
	tb.Helper()
	ir := baselineIR("llama-engine", "default", int32(shape.instances))
	setRunnersOfShape(ir, shape)
	ir.Status = *irstatustest.LogicalStatus(irstatustest.ReadySinceRows(shape.instances))
	count := int32(shape.instances)
	ir.Status.ObservedGeneration = ir.Generation
	ir.Status.ReadyReplicas, ir.Status.ServingReplicas, ir.Status.AvailableReplicas = count, count, count
	ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = count, count
	ir.Status.UpdateRevision = irstatustest.Revision
	selection, err := irstatus.SelectCandidate(&ir.Status, publicationColumnBound)
	if err != nil || selection.Selected != irstatus.EncodingColumnarV2 {
		tb.Fatalf("%s: SelectCandidate() = %+v, %v; the column form must be selected", shape.name, selection, err)
	}
	stored := ir.DeepCopy()
	stored.Status = *selection.SelectedCandidate().Status

	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	pods := statusPublicationPods(ir, shape)
	var slices []discoveryv1.EndpointSlice
	for _, obj := range publicationEndpointSlices(ir, component, pods) {
		slices = append(slices, *obj.(*discoveryv1.EndpointSlice))
	}

	replicaReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceReplica{})
	writes := fakeclient.CountingWrites()
	apiserver := fakeclient.New(tb,
		fakeclient.WithObjects(stored),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		replicaReads, writes)
	decoder := irstatus.NewDecoder(publicationColumnBound)
	reconciler := &Reconciler{
		Client:                &slicesFromMemory{Client: apiserver, slices: slices},
		APIReader:             apiserver,
		Log:                   logf.Log.WithName("status-publication"),
		Recorder:              record.NewFakeRecorder(16),
		Expectations:          workloadtypes.NewExpectations(),
		InstanceStatusDecoder: decoder,
		InstanceStatusTarget:  irstatus.EncodingColumnarV2,
	}
	list, _ := passListOf(tb, reconciler.Client, pods)
	f := &statusPublicationFixture{
		reconciler:   reconciler,
		key:          client.ObjectKeyFromObject(stored),
		pods:         pods,
		list:         list,
		plan:         statusPublicationPlan(component, shape),
		target:       &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: irstatustest.Revision, Namespace: ir.Namespace}},
		apiserver:    apiserver,
		replicaReads: replicaReads,
		writes:       writes,
	}
	f.decodePassCopy(tb)
	f.settle(tb)
	// The measured pass decodes its copy from the store, as every pass does.
	f.decodePassCopy(tb)
	return f
}

// setRunnersOfShape gives the replica the shape's runners: the one default
// runner it has for a single-pod Instance, a leader and the workers for a
// gang.
func setRunnersOfShape(ir *v1beta1.InferenceReplica, shape statusPublicationShape) {
	if shape.pods <= 1 {
		return
	}
	template := ir.Spec.Runners[0].Template
	ir.Spec.Runners = []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
		{Name: v1beta1.RunnerNameWorker, Size: int32(shape.pods - 1), Template: *template.DeepCopy()},
	}
}

// statusPublicationPods are the Component's pods at rest: one serving pod
// per single-pod Instance, a serving leader and workers per gang, bound
// over the nodes, every pod with its own address.
func statusPublicationPods(ir *v1beta1.InferenceReplica, shape statusPublicationShape) []*corev1.Pod {
	hash := query.RevisionFromName(irstatustest.Revision).Hash()
	pods := make([]*corev1.Pod, 0, shape.instances*shape.pods)
	add := func(index int, runner string, ordinal int) {
		pod := podForIR(ir, int32(index), runner, int32(ordinal), true, true)
		pod.Labels[query.LabelRevisionHash] = hash
		if shape.pods > 1 {
			pod.Labels[query.LabelPodGroup] = fmt.Sprintf("%s-%d", ir.Name, index)
		}
		n := len(pods)
		pod.Spec.NodeName = fmt.Sprintf("node-%d", n%publicationNodes)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = fmt.Sprintf("10.%d.%d.%d", n/65536%256, n/256%256, n%256)
		pods = append(pods, pod)
	}
	for i := 0; i < shape.instances; i++ {
		if shape.pods == 1 {
			add(i, string(v1beta1.RunnerNameDefault), 0)
			continue
		}
		add(i, string(v1beta1.RunnerNameLeader), 0)
		for ordinal := 0; ordinal < shape.pods-1; ordinal++ {
			add(i, string(v1beta1.RunnerNameWorker), ordinal)
		}
	}
	return pods
}

// statusPublicationPlan is the plan of the shape's Component, every
// Instance on its first attempt: one default runner per single-pod
// Instance, a leader and the workers per gang.
func statusPublicationPlan(component workloadtypes.ComponentType, shape statusPublicationShape) workloadtypes.ComponentPlan {
	if shape.pods == 1 {
		return publicationPlan(component, shape.instances)
	}
	plan := workloadtypes.ComponentPlan{
		Component: component,
		Replicas:  int32(shape.instances),
		Instances: make([]workloadtypes.InstancePlan, shape.instances),
	}
	for i := range plan.Instances {
		plan.Instances[i] = workloadtypes.InstancePlan{
			Index: int32(i), Incarnation: 1,
			Runners: []workloadtypes.RunnerPlan{
				{Name: workloadtypes.RunnerLeader, Size: 1},
				{Name: workloadtypes.RunnerWorker, Size: int32(shape.pods - 1)},
			},
		}
	}
	return plan
}

// decodePassCopy reads the replica from the store and decodes it, as a
// pass decodes its entry read from the cache; the copy is the one the
// status write is given.
func (f *statusPublicationFixture) decodePassCopy(tb testing.TB) {
	tb.Helper()
	passCopy := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(f.apiserver, f.reconciler.InstanceStatusDecoder), f.key, passCopy); err != nil {
		tb.Fatalf("decode the pass's copy: %v", err)
	}
	f.passCopy = passCopy
	f.instancesAtStart = instanceIndices(passCopy.Status.InstanceStatuses)
}

// run is one status write of a pass over the fixture.
func (f *statusPublicationFixture) run(tb testing.TB) {
	tb.Helper()
	if _, err := f.reconciler.aggregateAndWriteStatus(context.Background(), f.passCopy, f.pods, f.list, f.plan, f.target,
		everyNodePresent{}, false, nil, f.instancesAtStart); err != nil {
		tb.Fatalf("aggregateAndWriteStatus: %v", err)
	}
}

// runCounting runs one status write and returns the replica's live reads
// and the writes it made.
func (f *statusPublicationFixture) runCounting(tb testing.TB) (replicaReads, writes int) {
	tb.Helper()
	readsBefore, writesBefore := f.replicaReads.Count(), f.writes.Count()
	f.run(tb)
	return f.replicaReads.Count() - readsBefore, f.writes.Count() - writesBefore
}

// settle runs status writes until one writes nothing: the first ones write
// what the fixture leaves to the controller.
func (f *statusPublicationFixture) settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		if _, writes := f.runCounting(tb); writes == 0 {
			return
		}
	}
	tb.Fatalf("the replica did not come to rest in 8 status writes")
}

// holdAtRest holds one status write over the resting fixture to the golden's
// rows named for the shape: the replica's live reads exactly and none, the
// allocations and the bytes within the tolerance, and no write.
func (f *statusPublicationFixture) holdAtRest(t *testing.T, golden *allocbudget.File, shape string) {
	t.Helper()
	replicaReads, writes := f.runCounting(t)
	golden.CheckCount(shape+"/replica-live-reads", int64(replicaReads))
	switch {
	case replicaReads != 0:
		t.Errorf("%s: the status write read the replica live %d times; a status the pass's copy already carries is answered without a read", shape, replicaReads)
	case writes != 0:
		t.Errorf("%s: the status write wrote %d times; a replica at rest is not written", shape, writes)
	}
	golden.Check(shape+"/allocations", func() { f.run(t) })
	golden.CheckBytes(shape+"/bytes", func() { f.run(t) })
}

// Replica tests configure the grace period for a missing leader.

// setLeaderGoneGrace sets spec.lifecycle.leaderGoneGracePeriod on a replica
// and keeps whatever else its lifecycle block holds.
func setLeaderGoneGrace(ir *v1beta1.InferenceReplica, grace time.Duration) {
	if ir.Spec.Lifecycle == nil {
		ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{}
	}
	ir.Spec.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: grace}
}
