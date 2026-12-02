package replay

import (
	"context"
	"encoding/json"

	"fmt"

	"github.com/go-logr/logr"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/validation"
)

func primaryRunner(view *v1beta1.RoleView) *v1beta1.RunnerSpec {
	if view.Leader != nil {
		return view.Leader.Runner
	}
	return view.Runner
}

func runnerProbe(view *v1beta1.RoleView) *corev1.Probe {
	if r := primaryRunner(view); r != nil {
		return r.ReadinessProbe
	}
	return nil
}

// A service can override the primary runner even when its image comes from the runtime.
func (d *driver) setRunnerProbe(spec *v1beta1.InferenceServiceSpec, c v1beta1.ComponentType, probe *corev1.Probe) error {
	view := v1beta1.SpecOf(spec, c)
	if r := primaryRunner(view); r != nil {
		r.ReadinessProbe = probe.DeepCopy()
		empty := &v1beta1.RunnerSpec{Container: corev1.Container{Name: r.Name}}
		if probe != nil || !equality.Semantic.DeepEqual(r, empty) {
			return nil
		}
	}
	var runner *v1beta1.RunnerSpec
	if probe != nil {
		runner = &v1beta1.RunnerSpec{Container: corev1.Container{ReadinessProbe: probe.DeepCopy()}}
	}
	if view.Leader != nil {
		if runner != nil {
			cs := d.service.Components[string(c)]
			runner.Name = d.memberTemplate(cs.Workers, cs.Image, cs.Env).PodSpec.Containers[0].Name
		}
		view.Leader.Runner = runner
		return nil
	}
	// The view can edit an existing runner. Decode the role's field to attach or remove its pointer.
	fields, err := json.Marshal(map[v1beta1.ComponentType]map[string]*v1beta1.RunnerSpec{c: {"runner": runner}})
	if err != nil {
		return err
	}
	return json.Unmarshal(fields, spec)
}

// Each revision keeps the probes OME rendered for its primary and worker pods.
type runnerProbes struct {
	primary, worker *corev1.Probe
}

func (p runnerProbes) equal(other runnerProbes) bool {
	return equality.Semantic.DeepEqual(p.primary, other.primary) && equality.Semantic.DeepEqual(p.worker, other.worker)
}

func (p runnerProbes) apply(t revision.Template) {
	t.PodSpec.Containers[0].ReadinessProbe = p.primary.DeepCopy()
	if t.WorkerPodSpec != nil {
		t.WorkerPodSpec.Containers[0].ReadinessProbe = p.worker.DeepCopy()
	}
}

func (d *driver) renderRunnerProbes(ctx context.Context, isvc *v1beta1.InferenceService, c v1beta1.ComponentType) (runnerProbes, error) {
	view := v1beta1.SpecOf(&isvc.Spec, c)
	var inherited *corev1.Probe
	if d.runtime != nil {
		inherited = d.runtime.runner(c).ReadinessProbe
	}
	if inherited == nil && runnerProbe(view) == nil {
		return runnerProbes{}, nil
	}
	runner := &v1beta1.RunnerSpec{Container: corev1.Container{Name: d.runnerContainerName(), Image: d.imageOf(c), ReadinessProbe: inherited}}
	rt := runnerRuntime(runner, view.Leader != nil)
	roles, err := isvcutils.MergeRuntimeRoleSpecs(isvc, rt, logr.Discard())
	if err != nil {
		return runnerProbes{}, err
	}
	piece := &render.Piece{Client: d.cluster.cli, Runtime: rt}
	rendered, err := render.RenderComponent(ctx, piece, isvc, roles, c)
	if err != nil {
		return runnerProbes{}, err
	}
	probes := runnerProbes{primary: rendered.Primary.Containers[0].ReadinessProbe}
	if rendered.Worker != nil {
		probes.worker = rendered.Worker.Containers[0].ReadinessProbe
	}
	return probes, nil
}

func runnerRuntime(runner *v1beta1.RunnerSpec, gang bool) *v1beta1.ServingRuntimeSpec {
	rt := &v1beta1.ServingRuntimeSpec{
		EngineConfig: &v1beta1.EngineSpec{Runner: runner}, DecoderConfig: &v1beta1.DecoderSpec{Runner: runner},
		RouterConfig: &v1beta1.RouterSpec{Runner: runner}, EncoderConfig: &v1beta1.EncoderSpec{Runner: runner},
	}
	if gang {
		leader, worker := &v1beta1.LeaderSpec{Runner: runner}, &v1beta1.WorkerSpec{Runner: runner}
		rt.EngineConfig.Leader, rt.EngineConfig.Worker = leader, worker
		rt.DecoderConfig.Leader, rt.DecoderConfig.Worker = leader, worker
	}
	return rt
}

func setTemplateGroups(before, after *v1beta1.InferenceServiceSpec, groups []v1beta1.RolloutGroup) error {
	if groups == nil {
		return nil
	}
	if after.Rollout == nil {
		after.Rollout = &v1beta1.RolloutSpec{}
	}
	after.Rollout.Groups = groups
	if err := validation.ValidateCoordination(after); err != nil {
		return fmt.Errorf("replay: %s: %w", TemplateAnnotations, err)
	}
	return validation.ValidateRolloutOrderingEnforcedUpdate(before, after)
}
