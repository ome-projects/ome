// Package fleetfixture builds one example replica at rest for the
// controllers' pass measurements: the shapes, the replica's spec, its rows,
// its pods and their endpoint slices, example operator configuration, and
// the pass helpers the measurements share. It is test support
// only: no production package imports it.
package fleetfixture

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Shape sets the number of Instances and the number of pods in each.
type Shape struct {
	Name            string
	Instances, Pods int
}

// Shapes are the example sizes the budgets hold: 4,000 single-pod
// Instances, a quarter of that, and 160 gangs of eight.
func Shapes() []Shape {
	return []Shape{
		{Name: "1000x1", Instances: 1000, Pods: 1},
		{Name: "4000x1", Instances: 4000, Pods: 1},
		{Name: "160x8", Instances: 160, Pods: 8},
	}
}

const (
	// Namespace and Service name the service the replica belongs to.
	Namespace = "fleet"
	Service   = "fleet"
	// Component is the role the replica serves.
	Component = v1beta1.EngineComponent
	// Image is the serving image every pod runs.
	Image = "serving:v1"
	// DecodeBound is the configured row bound (omenativeStatus.maxDecodedInstances).
	DecodeBound = 20000
	// ConfigCacheTTL is the manager's config cache TTL.
	ConfigCacheTTL = 30 * time.Second
	// nodes is how many nodes the pods spread over.
	nodes = 64
	// endpointsPerSlice is the endpoint controller's slice size.
	endpointsPerSlice = 100
)

// ReplicaName is the replica the service projects for the Component.
func ReplicaName() string { return Service + "-" + string(Component) }

// OperatorConfig is the inferenceservice-config ConfigMap with the blocks
// the passes load: a lifecycle block (without the
// grace period for a pod that never starts, which a replica at rest has no
// use for), the coordination tolerance, the deploy defaults, and the ingress
// block with ingress creation disabled.
func OperatorConfig() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
		Data: map[string]string{
			"lifecycle": `{
  "scaleUpPodBatchSize": 100, "scaleDownPodBatchSize": 100, "scaleDownRequeueInterval": "5s",
  "repairBatchSize": 10, "revisionHistoryLimit": 10, "retryBlockHistoryLimit": 3,
  "updateRetry": {"maxAttempts": 3, "initialDelay": "1m", "maxDelay": "30m", "multiplier": 2.0},
  "instanceReadyTimeout": "30m", "unschedulableGracePeriod": "15m",
  "abandonedReplacementGracePeriod": "30s", "gangScheduleTimeout": {"min": "60s", "max": "600s"},
  "audit": {"maxInFlightMigrations": 3, "maxMigrationsPerWindow": 10, "window": "1h"},
  "requeue": {"operation": "5s", "gate": "3s"}, "autoMigrate": {"maxAttempts": 3},
  "teardown": {"deadline": "30m"}
}`,
			"coordination": `{"defaultRatioTolerancePercent": 20}`,
			"deploy": `{"defaultDeploymentMode": "RawDeployment",
  "replicas": {"defaultMinReplicas": 1, "defaultMaxReplicas": {"engine": 3, "decoder": 3, "encoder": 3, "router": 2}}}`,
			"ingress": `{"ingressGateway": "istio-system/ingress-gateway",
  "ingressService": "istio-ingressgateway.istio-system.svc.cluster.local", "ingressDomain": "svc.cluster.local",
  "domainTemplate": "{{ .Name }}.{{ .Namespace }}.{{ .IngressDomain }}", "urlScheme": "http",
  "disableIngressCreation": true}`,
		},
	}
}

// Logger is the manager's logger shape: zap at the info level, written
// nowhere.
func Logger(name string) logr.Logger {
	return zap.New(zap.WriteTo(io.Discard)).WithName(name)
}

// UpdateStrategy is an example update strategy: RecreatePod at ten
// percent.
func UpdateStrategy() *v1beta1.UpdateStrategy {
	tenPercent := intstr.FromString("10%")
	return &v1beta1.UpdateStrategy{
		Type:          v1beta1.UpdateStrategyRecreatePod,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &tenPercent},
	}
}

// Replica is the replica the service projects for the shape: the
// controller-write annotation, the service as controller, one default
// runner or a leader with workers, the strategy, no status.
func Replica(shape Shape) *v1beta1.InferenceReplica {
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{Name: constants.MainContainerName, Image: Image}},
	}}
	runners := []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1, Template: template}}
	if shape.Pods > 1 {
		runners = []v1beta1.Runner{
			{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
			{Name: v1beta1.RunnerNameWorker, Size: int32(shape.Pods - 1), Template: *template.DeepCopy()},
		}
	}
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name: ReplicaName(), Namespace: Namespace, UID: types.UID(ReplicaName() + "-uid"), Generation: 1,
			Annotations: map[string]string{
				constants.InferenceReplicaControllerWriteAnnotationKey:  constants.InferenceReplicaControllerWriteAnnotationVal,
				constants.InferenceReplicaParentGenerationAnnotationKey: "1",
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(Parent(), v1beta1.SchemeGroupVersion.WithKind("InferenceService"))},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: Service},
			Component: Component,
			Replicas:  ptr.To(int32(shape.Instances)),
			Runners:   runners,
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: UpdateStrategy()},
		},
	}
}

// Parent is the service the replica belongs to, as the replica controller
// reads it for its annotations and rollout groups.
func Parent() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: Service, Namespace: Namespace, UID: types.UID(Service + "-isvc-uid"), Generation: 1,
	}}
}

// Rows are the rows a replica at rest carries: every Instance Ready on
// revision with all its pods serving and available, each with its own
// readySince, as the controller stores them for a serving replica.
func Rows(shape Shape, revision string) []v1beta1.OMENativeInstanceStatus {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	rows := make([]v1beta1.OMENativeInstanceStatus, shape.Instances)
	for i := range rows {
		readySince := metav1.NewTime(start.Add(time.Duration(i) * 11 * time.Second))
		rows[i] = v1beta1.OMENativeInstanceStatus{
			Index:             int32(i),
			Incarnation:       1,
			Phase:             v1beta1.OMENativeInstanceReady,
			RunningRevision:   revision,
			PodCount:          int32(shape.Pods),
			ServingPodCount:   int32(shape.Pods),
			AvailablePodCount: int32(shape.Pods),
			Admitted:          true,
			ReadySince:        &readySince,
		}
	}
	return rows
}

// Counters fills the counters of a replica at rest onto status: every
// Instance counted on every counter, both revisions equal, the generation
// observed.
func Counters(status *v1beta1.InferenceReplicaStatus, shape Shape, revision string, generation int64) {
	n := int32(shape.Instances)
	status.ObservedGeneration = generation
	status.Replicas, status.ReadyReplicas, status.ServingReplicas, status.AvailableReplicas = n, n, n, n
	status.UpdatedReplicas, status.UpdatedReadyReplicas = n, n
	status.CurrentRevision, status.UpdateRevision = revision, revision
}

// Pods are the replica's pods as the engine renders and the kubelet runs
// them: Ready and serving, each on a node, carrying the revision hash their
// row runs.
func Pods(ir *v1beta1.InferenceReplica, shape Shape, revisionHash string) []client.Object {
	var pods []client.Object
	// serial numbers every pod of the replica from zero, so each pod's
	// address is its own even when one Instance runs several pods.
	serial := 0
	add := func(index int, runner string, ordinal int) {
		p := pod(ir, index, runner, ordinal, revisionHash, serial)
		serial++
		if shape.Pods > 1 {
			p.Labels[query.LabelPodGroup] = query.PodGroupName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component), int32(index))
		}
		pods = append(pods, p)
	}
	for i := 0; i < shape.Instances; i++ {
		if shape.Pods == 1 {
			add(i, string(v1beta1.RunnerNameDefault), 0)
			continue
		}
		add(i, string(v1beta1.RunnerNameLeader), 0)
		for ordinal := 0; ordinal < shape.Pods-1; ordinal++ {
			add(i, string(v1beta1.RunnerNameWorker), ordinal)
		}
	}
	return pods
}

func pod(ir *v1beta1.InferenceReplica, index int, runner string, ordinal int, revisionHash string, serial int) *corev1.Pod {
	component := v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component)
	now := metav1.Now()
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(ir.NamePrefix(), component, int32(index), runner, int32(ordinal)),
			Namespace: ir.Namespace,
			UID:       types.UID(fmt.Sprintf("%s-%d-%s-%d-uid", ir.Name, index, runner, ordinal)),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: ir.NamePrefix(),
				constants.OMEComponentLabel:           string(ir.Spec.Component),
				query.LabelInstanceIdx:                strconv.Itoa(index),
				query.LabelInstanceIncarnation:        "1",
				query.LabelRunner:                     runner,
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelPodOrdinal:                 strconv.Itoa(ordinal),
				query.LabelRevisionHash:               revisionHash,
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
		},
		Spec: corev1.PodSpec{
			NodeName:   fmt.Sprintf("node-%d", index%nodes),
			Containers: []corev1.Container{{Name: constants.MainContainerName, Image: Image}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: fmt.Sprintf("10.%d.%d.%d", serial/65536%256, serial/256%256, serial%256),
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
				{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: now},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: now},
			},
		},
	}
}

// Nodes are the nodes the pods are bound to; a pod bound to a Node the
// cluster does not hold is read as gone.
func Nodes() []client.Object {
	out := make([]client.Object, 0, nodes)
	for i := 0; i < nodes; i++ {
		out = append(out, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}})
	}
	return out
}

// EndpointSlices are the headless Service's slices over pods, every pod a
// ready endpoint, at the endpoint controller's slice size.
func EndpointSlices(ir *v1beta1.InferenceReplica, pods []client.Object) []client.Object {
	serviceName := query.HeadlessServiceName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(ir.Spec.Component))
	var slices []client.Object
	for start := 0; start < len(pods); start += endpointsPerSlice {
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", serviceName, start/endpointsPerSlice), Namespace: ir.Namespace,
				Labels: map[string]string{discoveryv1.LabelServiceName: serviceName},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
		}
		for _, obj := range pods[start:min(start+endpointsPerSlice, len(pods))] {
			pod := obj.(*corev1.Pod)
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

// Pass is one controller's pass over the fixture, with the client calls it
// makes.
type Pass struct {
	Ops       *fakeclient.Operations
	Reconcile func(context.Context) error
}

// Run is one pass; a pass that fails ends the test.
func (p *Pass) Run(tb testing.TB) {
	tb.Helper()
	if err := p.Reconcile(context.Background()); err != nil {
		tb.Fatalf("pass: %v", err)
	}
}

// Settle runs passes until one writes nothing: the first passes add what
// the fixture leaves to the controller.
func (p *Pass) Settle(tb testing.TB) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		p.Ops.Reset()
		p.Run(tb)
		if Writes(p.Ops.APIServer()) == 0 {
			return
		}
	}
	tb.Fatalf("the object did not come to rest in 8 passes; the last pass still made %v", p.Ops.APIServer())
}

// Writes counts the apiserver requests that are not reads.
func Writes(requests map[string]int) int {
	n := 0
	for key, count := range requests {
		if !strings.HasPrefix(key, "get/") && !strings.HasPrefix(key, "list/") {
			n += count
		}
	}
	return n
}

// Total counts every call in m.
func Total(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

// HoldOperations holds one pass's calls to the golden: the reads the cache
// served under <shape>/cache/<verb>/<Kind>, the apiserver's requests under
// <shape>/apiserver/<verb>/<Kind>.
func HoldOperations(golden *allocbudget.File, shape string, ops *fakeclient.Operations) {
	for key, n := range ops.Cache() {
		golden.CheckExactCount(shape+"/cache/"+key, int64(n))
	}
	for key, n := range ops.APIServer() {
		golden.CheckExactCount(shape+"/apiserver/"+key, int64(n))
	}
}

// ReportOperations reports the calls per pass beside a benchmark's time.
func ReportOperations(b *testing.B, ops *fakeclient.Operations) {
	b.ReportMetric(float64(Total(ops.Cache()))/float64(b.N), "cache-reads/pass")
	b.ReportMetric(float64(Total(ops.APIServer()))/float64(b.N), "requests/pass")
}
