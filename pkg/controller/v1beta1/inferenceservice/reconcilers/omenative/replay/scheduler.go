package replay

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/podscheduler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
)

func (d *driver) schedulerName() string {
	if d.service.Runtime == nil {
		return ""
	}
	return d.service.Runtime.SchedulerName
}

// Single pods inherit the runtime runner's rendered image even when it supplies no arguments or environment.
func (r *runtimeFixture) rendersRunner(c v1beta1.ComponentType, workers int32) bool {
	return r != nil && (workers == 0 || r.hasRunnerFields(c))
}

// The service controller merges the runtime into each declared component before projecting its runner.
func (d *driver) projectionTemplate(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) (revision.Template, error) {
	cs := d.service.Components[string(c)]
	if cs.singleRunner || d.runtime.rendersRunner(c, cs.Workers) {
		return d.projectPushedRunner(isvc, c, cs)
	}
	tmpl := d.memberTemplate(cs.Workers, d.imageOf(c), cs.Env)
	if tmpl.WorkerPodSpec == nil && d.schedulerName() == "" {
		return tmpl, nil
	}
	runtime := &v1beta1.ServingRuntimeSpec{}
	runtime.SchedulerName = d.schedulerName()
	if tmpl.WorkerPodSpec != nil && d.runtime != nil {
		base := d.memberTemplate(cs.Workers, d.runtime.rendered(c), nil).PodSpec.Containers[0]
		leader := &v1beta1.LeaderSpec{Runner: &v1beta1.RunnerSpec{Container: base}}
		worker := &v1beta1.WorkerSpec{Runner: leader.Runner.DeepCopy()}
		if c == v1beta1.EngineComponent {
			runtime.EngineConfig = &v1beta1.EngineSpec{Leader: leader, Worker: worker}
		} else {
			runtime.DecoderConfig = &v1beta1.DecoderSpec{Leader: leader, Worker: worker}
		}
	}
	roles, err := isvcutils.MergeRuntimeRoleSpecs(isvc, runtime, logr.Discard())
	if err != nil {
		return revision.Template{}, fmt.Errorf("replay: merge runtime for %s: %w", c, err)
	}
	view := roles.View(c)
	if tmpl.WorkerPodSpec != nil {
		pods := render.PodSpecReconciler{}
		tmpl.WorkerPodSpec, err = pods.ReconcileWorkerPodSpec(isvc, &isvc.ObjectMeta, &view.Worker.PodSpec, view.Worker.Runner)
		if err != nil {
			return revision.Template{}, err
		}
		tmpl.PodSpec, err = pods.ReconcilePodSpec(isvc, &isvc.ObjectMeta, &view.Leader.PodSpec, view.Leader.Runner)
	} else {
		view.PodSpec.Containers = tmpl.PodSpec.Containers
		tmpl.PodSpec, err = isvcutils.ConvertPodSpec(view.PodSpec)
	}
	return tmpl, err
}

// A cached service can supply the gang's target while its spec matches the live service.
func (d *driver) recordGangTemplate(ctx context.Context, isvc *v1beta1.InferenceService, c v1beta1.ComponentType, tmpl revision.Template) error {
	if d.cluster.stalePass {
		live, err := d.liveService(ctx)
		if err != nil {
			return err
		}
		if !equality.Semantic.DeepEqual(isvc.Spec, live.Spec) {
			return nil
		}
	}
	m := d.members[c]
	next := d.versionFromTemplate(m, isvc.Spec.RolloutPairingProtocol(), tmpl)
	if next == m.desired {
		return nil
	}
	m.desired = next
	if m.target != nil || m.pendingTarget != nil {
		m.pendingTarget = next
	}
	return nil
}

func (d *driver) versionFromTemplate(m *member, protocol string, tmpl revision.Template) *memberVersion {
	cs := d.service.Components[string(m.component)]
	var worker corev1.Container
	if tmpl.WorkerPodSpec != nil {
		worker = tmpl.WorkerPodSpec.Containers[0]
	}
	return m.versionForRunners(tmpl.PodSpec.Containers[0], worker, protocol, cs).withServiceRunner(cs)
}

func (d *driver) requestedRunnerVersion(isvc *v1beta1.InferenceService, m *member, image, protocol string) (*memberVersion, error) {
	cs := d.service.Components[string(m.component)]
	if m.workers == 0 && d.runtime == nil {
		return m.version(image, protocol, cs), nil
	}
	tmpl, err := d.projectionTemplate(isvc, m.component)
	if err != nil {
		return nil, err
	}
	return d.versionFromTemplate(m, protocol, tmpl), nil
}

// Each version keeps its image and environment. Each runner gets its scheduler from the projected replica.
func (d *driver) versionTemplate(ir *v1beta1.InferenceReplica, m *member, version *memberVersion) revision.Template {
	tmpl := d.memberTemplate(m.workers, version.image, version.env)
	tmpl.PodSpec.Containers[0].Args = version.args
	if tmpl.WorkerPodSpec != nil {
		tmpl.WorkerPodSpec.Containers[0].Image = version.workerImage
		tmpl.WorkerPodSpec.Containers[0].Env = version.workerEnv
		tmpl.WorkerPodSpec.Containers[0].Args = version.workerArgs
	}
	version.probes.apply(tmpl)
	for _, runner := range ir.Spec.Runners {
		switch runner.Name {
		case v1beta1.RunnerNameDefault, v1beta1.RunnerNameLeader:
			tmpl.PodSpec.SchedulerName = runner.Template.Spec.SchedulerName
		case v1beta1.RunnerNameWorker:
			if tmpl.WorkerPodSpec != nil {
				tmpl.WorkerPodSpec.SchedulerName = runner.Template.Spec.SchedulerName
			}
		}
	}
	return tmpl
}

// A pod must request the runtime's scheduler from creation until deletion begins.
func (d *driver) checkPodSchedulers(ctx context.Context, tick int) error {
	service := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.opts.ServiceName}
	return podscheduler.Check(ctx, d.cluster.cli, service, d.schedulerName(), tick)
}
