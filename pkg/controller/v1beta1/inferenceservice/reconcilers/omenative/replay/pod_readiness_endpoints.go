package replay

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/service"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func (d *driver) ensureProbeHeadlessService(ctx context.Context, m *member) error {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	labels := d.selectorLabels(m.component)
	name := query.HeadlessServiceName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(m.component))
	return d.cluster.staging(func() error {
		return service.ReconcileHeadlessService(ctx, d.cluster.cli, types.PerComponentServiceSpec{
			Name: name, Namespace: ir.Namespace, Labels: labels, Selector: labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ir, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
		})
	})
}

// The replica reads available pods from the component's headless Service.
// Each pod must also have held Ready for its configured window.
func (d *driver) probeAvailability(ctx context.Context, m *member) (map[int32]int32, error) {
	if !m.publishesHeadlessEndpoints() && !m.workloadResize {
		return nil, nil
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return nil, err
	}
	name := query.HeadlessServiceName(ir.NamePrefix(), v1beta1convert.ComponentTypeToWorkload(m.component))
	available, err := status.AvailablePodSet(ctx, d.cluster.cli, ir.Namespace, name)
	if err != nil {
		return nil, err
	}
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return nil, err
	}
	pods := make([]*corev1.Pod, 0, len(live.Items))
	for i := range live.Items {
		pods = append(pods, &live.Items[i])
	}
	counts := make(map[int32]int32)
	window := status.AvailabilityWindow{MinReadySeconds: ir.Spec.MinReadySeconds, Now: d.clock.Now()}
	for index, set := range query.BucketPodsByInstanceIdx(pods) {
		counts[index], _ = status.CountAvailablePods(set, available, window)
	}
	return counts, nil
}
