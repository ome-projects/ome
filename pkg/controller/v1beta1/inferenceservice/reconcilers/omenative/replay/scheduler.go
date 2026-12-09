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
func (replay *driver) projectionTemplate(isvc *v1beta1.InferenceService, component v1beta1.ComponentType) (revision.Template, error) {
	state := replay.service.Components[string(component)]
	if state.singleRunner || replay.runtime.rendersRunner(component, state.Workers) {
		return replay.projectPushedRunner(isvc, component, state)
	}
	template := replay.memberTemplate(state.Workers, replay.imageOf(component), state.Env)
	if template.WorkerPodSpec == nil && replay.schedulerName() == "" {
		return template, nil
	}
	roles, failure := isvcutils.MergeRuntimeRoleSpecs(isvc, replay.runtimeForProjection(component, state, template), logr.Discard())
	if failure != nil {
		return revision.Template{}, fmt.Errorf("replay: merge runtime for %s: %w", component, failure)
	}
	return templateFromMergedView(isvc, roles.View(component), template)
}

// Both gang runners can inherit the runtime image when the service leaves their images open.
func (replay *driver) runtimeForProjection(component v1beta1.ComponentType, state ComponentState, template revision.Template) *v1beta1.ServingRuntimeSpec {
	runtime := &v1beta1.ServingRuntimeSpec{}
	runtime.SchedulerName = replay.schedulerName()
	if template.WorkerPodSpec == nil || replay.runtime == nil {
		return runtime
	}
	base := replay.memberTemplate(state.Workers, replay.runtime.rendered(component), nil).PodSpec.Containers[0]
	leader := &v1beta1.LeaderSpec{Runner: &v1beta1.RunnerSpec{Container: base}}
	worker := &v1beta1.WorkerSpec{Runner: leader.Runner.DeepCopy()}
	if component == v1beta1.EngineComponent {
		runtime.EngineConfig = &v1beta1.EngineSpec{Leader: leader, Worker: worker}
	} else {
		runtime.DecoderConfig = &v1beta1.DecoderSpec{Leader: leader, Worker: worker}
	}
	return runtime
}

// A gang renders its worker before its leader, and a worker error returns
// no template. A single pod keeps its own containers on the merged fields.
func templateFromMergedView(isvc *v1beta1.InferenceService, view *v1beta1.RoleView, template revision.Template) (revision.Template, error) {
	if template.WorkerPodSpec == nil {
		view.PodSpec.Containers = template.PodSpec.Containers
		var failure error
		template.PodSpec, failure = isvcutils.ConvertPodSpec(view.PodSpec)
		return template, failure
	}
	pods := render.PodSpecReconciler{}
	var failure error
	template.WorkerPodSpec, failure = pods.ReconcileWorkerPodSpec(isvc, &isvc.ObjectMeta, &view.Worker.PodSpec, view.Worker.Runner)
	if failure != nil {
		return revision.Template{}, failure
	}
	template.PodSpec, failure = pods.ReconcilePodSpec(isvc, &isvc.ObjectMeta, &view.Leader.PodSpec, view.Leader.Runner)
	return template, failure
}

func (replay *driver) recordGangTemplate(callContext context.Context, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, template revision.Template) error {
	mayRecord, failure := replay.gangTemplateMayBeRecorded(callContext, isvc)
	if failure != nil {
		return failure
	}
	if !mayRecord {
		return nil
	}
	member := replay.members[component]
	member.recordDesiredVersion(replay.versionFromTemplate(member, isvc.Spec.RolloutPairingProtocol(), template))
	return nil
}

// A fresh pass records without reading the live service. A stale pass
// records only while the cached spec matches the live spec.
func (replay *driver) gangTemplateMayBeRecorded(callContext context.Context, isvc *v1beta1.InferenceService) (bool, error) {
	if !replay.cluster.stalePass {
		return true, nil
	}
	live, failure := replay.liveService(callContext)
	if failure != nil {
		return false, failure
	}
	return equality.Semantic.DeepEqual(isvc.Spec, live.Spec), nil
}

func (member *member) recordDesiredVersion(next *memberVersion) {
	if next == member.desired {
		return
	}
	member.desired = next
	if member.target != nil || member.pendingTarget != nil {
		member.pendingTarget = next
	}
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
