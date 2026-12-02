package replay

import (
	"encoding/json"
	"slices"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
)

func (v *memberVersion) workerProjectedOn(ir *v1beta1.InferenceReplica) bool {
	for _, runner := range ir.Spec.Runners {
		if runner.Name == v1beta1.RunnerNameWorker {
			cs := runner.Template.Spec.Containers
			return len(cs) > 0 && cs[0].Image == v.workerImage && slices.Equal(cs[0].Args, v.workerArgs) && apiequality.Semantic.DeepEqual(cs[0].Env, v.workerEnv)
		}
	}
	return true
}

type runnerFields struct {
	Runner *v1beta1.RunnerSpec `json:"runner,omitempty"`
	Leader *runnerFields       `json:"leader,omitempty"`
	Worker *runnerFields       `json:"worker,omitempty"`
}

// Decode the named role fields into the typed API object that the service controller reads.
func writeRunnerFields(object any, fields map[string]runnerFields) error {
	if len(fields) == 0 {
		return nil
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, object)
}

func (d *driver) setPushedRunners(spec *v1beta1.InferenceServiceSpec) error {
	fields := map[string]runnerFields{}
	for name, cs := range d.service.Components {
		if cs.singleRunner && (cs.Image != "" || len(cs.Env) != 0) {
			fields[name] = runnerFields{Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Image: cs.Image, Env: cs.Env}}}
		}
	}
	return writeRunnerFields(spec, fields)
}

// Read the service from this pass. A delayed service read must render the runner it actually saw.
func (d *driver) projectPushedRunner(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, cs ComponentState) (revision.Template, error) {
	var inherited corev1.Container
	if d.runtime != nil {
		inherited = d.runtime.runner(c)
	}
	base := d.memberTemplate(cs.Workers, inherited.Image, inherited.Env)
	base.PodSpec.Containers[0].Args = inherited.Args
	primary := runnerFields{Runner: &v1beta1.RunnerSpec{Container: base.PodSpec.Containers[0]}}
	fields := primary
	if cs.Workers > 0 {
		fields = runnerFields{Leader: &primary, Worker: &primary}
	}
	role, _ := v1beta1.RoleOf(c)
	runtime := &v1beta1.ServingRuntimeSpec{}
	runtime.SchedulerName = d.schedulerName()
	if err := writeRunnerFields(runtime, map[string]runnerFields{role.RuntimeField: fields}); err != nil {
		return revision.Template{}, err
	}
	roles, err := isvcutils.MergeRuntimeRoleSpecs(isvc, runtime, logr.Discard())
	if err != nil {
		return revision.Template{}, err
	}
	view := roles.View(c)
	pods, runner := view.PodSpec, view.Runner
	renderer := &render.PodSpecReconciler{}
	if cs.Workers > 0 {
		pods, runner = &view.Leader.PodSpec, view.Leader.Runner
		base.WorkerPodSpec, err = renderer.ReconcileWorkerPodSpec(isvc, &isvc.ObjectMeta, &view.Worker.PodSpec, view.Worker.Runner)
		if err != nil {
			return revision.Template{}, err
		}
	}
	base.PodSpec, err = renderer.ReconcilePodSpec(isvc, &isvc.ObjectMeta, pods, runner)
	return base, err
}
