// Package podscheduler checks which scheduler the pods in a replay request.
package podscheduler

import (
	"cmp"
	"context"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
)

// Project fills each runner's template from the component that OME renders for the service.
func Project(ctx context.Context, component v1beta1.ComponentType, runtimeScheduler string, tmpl revision.Template) error {
	if runtimeScheduler == "" {
		return nil
	}
	isvc := &v1beta1.InferenceService{}
	if !v1beta1.DeclareRole(&isvc.Spec, component) {
		return fmt.Errorf("replay: cannot project the runtime scheduler onto component %q", component)
	}
	view := v1beta1.SpecOf(&isvc.Spec, component)
	view.PodSpec.SchedulerName = tmpl.PodSpec.SchedulerName
	view.PodSpec.Containers = tmpl.PodSpec.Containers
	if tmpl.WorkerPodSpec != nil {
		leader := &v1beta1.LeaderSpec{}
		worker := &v1beta1.WorkerSpec{Size: ptr.To(int(tmpl.WorkerSize))}
		if e := isvc.Spec.Engine; e != nil {
			e.Leader, e.Worker = leader, worker
		} else if d := isvc.Spec.Decoder; d != nil {
			d.Leader, d.Worker = leader, worker
		} else {
			return fmt.Errorf("replay: component %q does not have a worker template", component)
		}
	}
	runtime := &v1beta1.ServingRuntimeSpec{}
	runtime.SchedulerName = runtimeScheduler
	roles, err := isvcutils.MergeRuntimeRoleSpecs(isvc, runtime, logr.Discard())
	if err != nil {
		return fmt.Errorf("replay: merge runtime for %s: %w", component, err)
	}
	piece := &render.Piece{Client: fake.NewClientBuilder().Build(), Runtime: runtime}
	rendered, err := render.RenderComponent(ctx, piece, isvc, roles, component)
	if err != nil {
		return err
	}
	tmpl.PodSpec.SchedulerName = rendered.Primary.SchedulerName
	if tmpl.WorkerPodSpec != nil {
		tmpl.WorkerPodSpec.SchedulerName = rendered.Worker.SchedulerName
	}
	return nil
}

// Check reads every pod of the service from creation until deletion begins.
func Check(ctx context.Context, reader client.Reader, service client.ObjectKey, want string, tick int) error {
	if want == "" {
		return nil
	}
	pods := &corev1.PodList{}
	selector := client.MatchingLabels{constants.InferenceServicePodLabelKey: service.Name}
	if err := reader.List(ctx, pods, client.InNamespace(service.Namespace), selector); err != nil {
		return fmt.Errorf("replay: tick %d: list pods for scheduler check: %w", tick, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		// Kubernetes assigns its default scheduler when the create request leaves the name empty.
		name := cmp.Or(pod.Spec.SchedulerName, corev1.DefaultSchedulerName)
		if pod.DeletionTimestamp == nil && name != want {
			return fmt.Errorf("replay: tick %d: pod %s requests scheduler %q, runtime names %q", tick, pod.Name, name, want)
		}
	}
	return nil
}
