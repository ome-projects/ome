package schedulerrollout

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	fixture "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

const (
	domainKey                     = "example.com/domain"
	device    corev1.ResourceName = "example.com/device"
	v1Image                       = "example.com/runner:v1"
	v2Image                       = "example.com/runner:v2"
	namespace                     = "team-a"
	name                          = "example-model"
)

type shape struct {
	prefill, decode, domains, nodesPerDomain int
}

func (s shape) firstBatch() int { return (s.prefill + s.decode - 1) / s.decode }

func (p *pool) createNodes(t *testing.T, counts []int) {
	t.Helper()
	for i, n := range counts {
		domain := fmt.Sprintf("domain-%d", i)
		for j := range n {
			nodeName := fmt.Sprintf("%s-node-%02d", domain, j)
			if p.domains[nodeName] != "" {
				continue
			}
			p.createNode(t, nodeName, domain, map[string]string{domainKey: domain, corev1.LabelHostname: nodeName}, nodeCapacity())
		}
	}
}

func nodeCapacity() corev1.ResourceList {
	return corev1.ResourceList{
		device:                resource.MustParse("1"),
		corev1.ResourcePods:   resource.MustParse("1"),
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("8Gi"),
	}
}

func (p *pool) createNode(t *testing.T, nodeName, domain string, labels map[string]string, capacity corev1.ResourceList) corev1.Node {
	t.Helper()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels},
		Status: corev1.NodeStatus{
			Capacity: capacity, Allocatable: capacity,
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	require.NoError(t, p.Client.Create(t.Context(), node))
	// Without a node controller, admission's startup taint stays on a Ready node.
	node.Spec.Taints = nil
	require.NoError(t, p.Client.Update(t.Context(), node))
	p.domains[nodeName] = domain
	return *node
}

func podTemplate(image string) api.PodSpec {
	resources := corev1.ResourceList{device: resource.MustParse("1")}
	return api.PodSpec{
		SchedulerName:                 "ome-scheduler",
		TerminationGracePeriodSeconds: ptr.To(int64(60)),
		Containers: []corev1.Container{{
			Name:      constants.MainContainerName,
			Image:     image,
			Resources: corev1.ResourceRequirements{Requests: resources, Limits: resources},
		}},
	}
}

func component(count, unavailable int) api.ComponentExtensionSpec {
	return api.ComponentExtensionSpec{
		MinReplicas: ptr.To(count), MaxReplicas: count,
		Autoscaler: &api.ComponentAutoscaler{Class: api.AutoscalerNone},
		Lifecycle: &api.LifecycleSpec{UpdateStrategy: &api.UpdateStrategy{
			Type: api.UpdateStrategyRecreatePod,
			RollingUpdate: &api.RollingUpdate{
				MaxSurge:       ptr.To(intstr.FromInt(0)),
				MaxUnavailable: ptr.To(intstr.FromInt(unavailable)),
			},
		}},
	}
}

func (r *roll) serviceSpec(s shape) *api.InferenceService {
	pod := podTemplate(v1Image)
	engine := &api.EngineSpec{
		ComponentExtensionSpec: component(1, s.firstBatch()),
		PodSpec:                pod, TopologyKey: ptr.To(domainKey),
		Leader: &api.LeaderSpec{PodSpec: pod},
		Worker: &api.WorkerSpec{Size: ptr.To(r.prefillWidth - 1), PodSpec: pod},
	}
	decode := &api.DecoderSpec{
		ComponentExtensionSpec: component(s.decode, 1),
		PodSpec:                pod, TopologyKey: ptr.To(domainKey),
		Leader: &api.LeaderSpec{PodSpec: pod},
		Worker: &api.WorkerSpec{Size: ptr.To(3), PodSpec: pod},
	}
	svc := fixture.MakeInferenceService(name, r.ns).Runtime("runtime").DeploymentMode(constants.OMENative).Engine(engine).Decoder(decode).Obj()
	svc.Spec.Rollout = &api.RolloutSpec{Groups: []api.RolloutGroup{{
		Components: []api.ComponentType{api.EngineComponent, api.DecoderComponent},
		RollingUpdate: &api.GroupRollingUpdate{
			MaxSurge: ptr.To(intstr.FromInt(0)), MaxUnavailable: ptr.To(intstr.FromInt(s.firstBatch())),
		},
		MaintainRatio: &api.MaintainRatio{Tolerance: ptr.To(int32(5))},
	}}}
	return svc
}

func (p *pool) createRuntime(t *testing.T) {
	t.Helper()
	runtime := fixture.MakeClusterServingRuntime("runtime").SupportsModelFormat("example", true, 1).Obj()
	require.NoError(t, p.Client.Create(t.Context(), runtime))
}

func (r *roll) createService(t *testing.T, s shape) {
	t.Helper()
	require.NoError(t, r.Client.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: r.ns}}))
	svc := r.serviceSpec(s)
	if r.surge {
		update := svc.Spec.Decoder.Lifecycle.UpdateStrategy
		update.Type = api.UpdateStrategySurgeThenDrain
		update.RollingUpdate = &api.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt(1)), MaxUnavailable: ptr.To(intstr.FromInt(0))}
		svc.Spec.Rollout.Groups[0].RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	}
	require.NoError(t, r.Client.Create(t.Context(), svc))
}

func (r *roll) readService(t *testing.T) *api.InferenceService {
	t.Helper()
	svc := &api.InferenceService{}
	require.NoError(t, r.Client.Get(t.Context(), client.ObjectKey{Namespace: r.ns, Name: name}, svc))
	return svc
}

func (r *roll) fillPool(t *testing.T, count int) {
	t.Helper()
	svc := r.readService(t)
	before := svc.DeepCopy()
	svc.Spec.Engine.MinReplicas = ptr.To(count)
	svc.Spec.Engine.MaxReplicas = count
	require.NoError(t, r.Client.Patch(t.Context(), svc, client.MergeFrom(before)))
}

func (r *roll) pushVersion(t *testing.T, decodeOnly bool) int64 {
	t.Helper()
	svc := r.readService(t)
	before := svc.DeepCopy()
	pods := []*api.PodSpec{&svc.Spec.Decoder.PodSpec, &svc.Spec.Decoder.Leader.PodSpec, &svc.Spec.Decoder.Worker.PodSpec}
	if !decodeOnly {
		pods = append(pods, &svc.Spec.Engine.PodSpec, &svc.Spec.Engine.Leader.PodSpec, &svc.Spec.Engine.Worker.PodSpec)
	}
	for _, pod := range pods {
		pod.Containers[0].Image = v2Image
	}
	require.NoError(t, r.Client.Patch(t.Context(), svc, client.MergeFrom(before)))
	return svc.Generation
}
