package replay

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

// TemplateAnnotations edits one or more pod templates in one service write.
// Each replica names its new revision after the service projects the edit.
// The walk stages each batch and any loss of readiness separately.
const TemplateAnnotations = "spec.templateAnnotations"

func validateTemplateAnnotations(ev TimelineEvent) error {
	if ev.Variant != "" {
		return fmt.Errorf("replay: %s takes no variant", ev.ID)
	}
	if len(ev.Args.Annotations) == 0 && len(ev.Args.ReadinessProbes) == 0 {
		return fmt.Errorf("replay: %s needs an annotation patch or a readiness probe for at least one service component", ev.ID)
	}
	return nil
}

func applyTemplateAnnotations(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validateTemplateAnnotations(ev); err != nil {
		return "", err
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	next := live.DeepCopy()
	names := sets.List(sets.KeySet(ev.Args.Annotations).Union(sets.KeySet(ev.Args.ReadinessProbes)))
	probes := make(map[string]runnerProbes, len(names))
	changedComponents := sets.New[string]()
	for _, name := range names {
		changed, err := d.editComponentTemplate(&next.Spec, name, ev.Args)
		if err != nil {
			return "", err
		}
		probes[name], err = d.renderRunnerProbes(ctx, next, v1beta1.ComponentType(name))
		if err != nil {
			return "", err
		}
		if changed || !probes[name].equal(d.service.Components[name].probes) {
			changedComponents.Insert(name)
		}
	}
	if changedComponents.Len() == 0 {
		return "", fmt.Errorf("replay: %s does not change a pod revision", ev.ID)
	}
	if err := setTemplateGroups(&live.Spec, &next.Spec, ev.Args.Groups); err != nil {
		return "", err
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, next) }); err != nil {
		return "", err
	}
	detail := fmt.Sprintf("components=%s generation=%d", strings.Join(names, ","), next.Generation)
	if len(ev.Args.ReadinessProbes) != 0 {
		detail += " readinessProbes=" + strings.Join(slices.Sorted(maps.Keys(ev.Args.ReadinessProbes)), ",")
	}
	if ev.Args.Groups != nil {
		d.service.Groups, d.service.hasRollout = next.Spec.Rollout.Groups, true
		detail += fmt.Sprintf(" groups=%d", len(d.service.Groups))
	}
	for _, name := range names {
		m := d.members[v1beta1.ComponentType(name)]
		cs := d.service.Components[name]
		view := v1beta1.SpecOf(&next.Spec, m.component)
		cs.Annotations, cs.readinessProbe, cs.probes = view.Extension.Annotations, runnerProbe(view), probes[name]
		d.service.Components[name] = cs
		if !changedComponents.Has(name) {
			continue
		}
		version, err := d.requestedRunnerVersion(next, m, d.imageOf(m.component), m.desired.protocol)
		if err != nil {
			return "", err
		}
		m.recordAnnotationTarget(version)
	}
	return detail, nil
}

func (d *driver) editComponentTemplate(spec *v1beta1.InferenceServiceSpec, name string, args EventArgs) (bool, error) {
	m, err := d.member(name)
	if err != nil {
		return false, err
	}
	view := v1beta1.SpecOf(spec, m.component)
	prior := maps.Clone(revisionAnnotationsOf(view.Extension.Annotations))
	if patch, ok := args.Annotations[name]; ok {
		view.Extension.Annotations = patchAnnotations(view.Extension.Annotations, patch)
	}
	if err := d.checkRollingAnnotations(m, view.Extension.Annotations); err != nil {
		return false, err
	}
	changed := !maps.Equal(prior, revisionAnnotationsOf(view.Extension.Annotations))
	if probe, ok := args.ReadinessProbes[name]; ok {
		err = d.setRunnerProbe(spec, m.component, probe)
	}
	return changed, err
}

func (d *driver) checkRollingAnnotations(m *member, annotations map[string]string) error {
	if d.departed[m.component] {
		return fmt.Errorf("replay: %s: %s has left OMENative, so it has no replica to roll", TemplateAnnotations, m.component)
	}
	if mode := annotations[constants.DeploymentMode]; mode != "" && mode != string(constants.OMENative) {
		return fmt.Errorf("replay: %s: %s selects deployment mode %q, so its OMENative replica cannot roll", TemplateAnnotations, m.component, mode)
	}
	if errs := apivalidation.ValidateAnnotations(annotations, field.NewPath("spec", string(m.component), "annotations")); len(errs) > 0 {
		return fmt.Errorf("replay: %s: %w", TemplateAnnotations, errs.ToAggregate())
	}
	return nil
}

func revisionAnnotationsOf(annotations map[string]string) map[string]string {
	meta := revision.TemplateMeta(&metav1.ObjectMeta{Annotations: annotations})
	if meta == nil {
		return nil
	}
	return meta.Annotations
}

// A deleting pod keeps its name. During an annotation roll a stopped kubelet leaves each update to the replica.
func (d *driver) settlePods(ctx context.Context, m *member, target *memberVersion, trailing int32) error {
	if m.stoppedAnnotationRoll(target) {
		return nil
	}
	strategy, err := d.annotationRollStrategy(ctx, m)
	if err != nil {
		return err
	}
	pods := make([]podState, 0, len(m.rows))
	existing := m.podsForAnnotationRoll(target)
	inPlace := strategy == v1beta1.UpdateStrategyInPlaceOnly || strategy == v1beta1.UpdateStrategyInPlaceIfPossible
	rebuild := strategy == v1beta1.UpdateStrategyRecreatePod || (inPlace && m.workers > 0)
	previous := m.current
	m.current, m.promoteStaged, m.failedAttempts = target, true, 0
	for i := range m.rows {
		row := &m.rows[i]
		if held := m.stoppedTrailingPods(row.index, i < int(trailing)); len(held) != 0 {
			pods = append(pods, held...)
			if row.running != target {
				m.current = previous
			}
			continue
		}
		group := existing[row.index]
		pods = append(pods, group.retained...)
		// A gang needs every old name to be free before any replacements can start.
		waitForPods := len(group.retained) > 0 && (m.workers > 0 || len(group.live) == 0)
		if waitForPods && row.running != target {
			m.current = previous
		}
		if waitForPods || (i < int(trailing) && row.recreate != nil) {
			pods = append(pods, group.live...)
			continue
		}
		running := target
		if i < int(trailing) {
			// A later batch leaves the trailing pods on the revision they still run.
			running = previous
			if previous == target && row.running != nil {
				running = row.running
			}
		}
		if err := d.checkGangSettlement(m, row, running); err != nil {
			return err
		}
		probeChanged := m.workers == 0 && row.running != nil && !row.running.probes.equal(running.probes)
		if probeChanged && strategy == v1beta1.UpdateStrategyInPlaceOnly && len(group.live) > 0 {
			return fmt.Errorf("replay: %s Instance %d cannot change its readiness probe in place", m.component, row.index)
		}
		if (rebuild || (probeChanged && inPlace)) && row.recreate == nil && row.running != nil && running != row.running {
			row.rebuilds++
		}
		row.recreate = nil

		row.refill = nil
		row.phase, row.served = v1beta1.OMENativeInstanceReady, true
		row.running, row.target = running, nil
		if trailing == 0 {
			row.readySince = d.clock.Now()
		}
		ready := m.readyPods(*row)
		if m.workers == 0 && len(group.live) > 0 {
			ready[0] = settleSinglePod(ready[0], group, inPlace, d.clock.Now())
		}
		pods = append(pods, ready...)
	}
	m.pods = pods
	return nil
}

// A batch that leaves an Instance on its version also leaves its stopped pod and its peers as they are.
func (m *member) stoppedTrailingPods(index int32, trailing bool) []podState {
	if !trailing || !slices.ContainsFunc(m.pods, func(p podState) bool { return p.index == index && p.kubeletStopped }) {
		return nil
	}
	var pods []podState
	for _, p := range m.pods {
		if p.index == index {
			pods = append(pods, p)
		}
	}
	return pods
}

func (d *driver) annotationRollStrategy(ctx context.Context, m *member) (v1beta1.UpdateStrategyType, error) {
	if !m.templateEdited {
		return "", nil
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	lc := ir.Spec.Lifecycle
	if lc == nil || lc.UpdateStrategy == nil {
		return "", nil
	}
	return lc.UpdateStrategy.Type, nil
}

type podsForBatch struct {
	live, retained []podState
}

func (m *member) podsForAnnotationRoll(target *memberVersion) map[int32]podsForBatch {
	if target == nil {
		return nil
	}
	// Once every pod has the target annotations, convergence can finish a
	// same-revision repair by creating a fresh pod under the deleting pod's name.
	rolling := m.templateEdited && slices.ContainsFunc(m.pods, func(p podState) bool {
		return p.version.annotationsOrProbesDiffer(target)
	})
	stoppedDuringDeletion := slices.ContainsFunc(m.pods, func(p podState) bool {
		return p.terminating && p.kubeletStopped
	})
	byIndex := make(map[int32]podsForBatch)
	for _, p := range m.pods {
		row := m.row(p.index)
		rebuilding := row != nil && row.recreate != nil
		if !m.templateEdited && !rebuilding && !stoppedDuringDeletion {
			continue
		}
		group := byIndex[p.index]
		if p.kubeletStopped || (p.terminating && (rolling || rebuilding)) {
			group.retained = append(group.retained, p)
		} else if !p.terminating {
			group.live = append(group.live, p)
		}
		byIndex[p.index] = group
	}
	return byIndex
}

func (v *memberVersion) annotationsOrProbesDiffer(target *memberVersion) bool {
	return v != nil && (!maps.Equal(v.annotations, target.annotations) || !v.probes.equal(target.probes))
}

func settleSinglePod(fresh podState, group podsForBatch, inPlace bool, now time.Time) podState {
	p := group.live[0]
	if len(group.retained) > 0 {
		// The old pod still owns its name. Settle the batch at its peer's ordinal.
		fresh.ordinal = p.ordinal
	}
	for _, peer := range group.live {
		if peer.version == fresh.version && peer.rebuilds == fresh.rebuilds {
			peer.reportReadiness(true, now)
			return peer
		}
	}
	if !inPlace || len(group.live) != 1 || p.rebuilds != fresh.rebuilds || fresh.version == nil || p.version == nil ||
		p.version.protocol != fresh.version.protocol || !p.version.sameRunner(fresh.version.image, fresh.version.env, fresh.version.args) || !p.version.probes.equal(fresh.version.probes) {
		return fresh
	}
	if p.version != fresh.version && p.patchFrom == nil {
		p.patchFrom = p.version
	}
	if p.version != fresh.version {
		p.finishRunnerImage(fresh.version.image, now)
	}
	p.version = fresh.version
	p.reportReadiness(true, now)
	return p
}

// A completed batch restores the template's image. A runner that started
// the other image records its exit and the start of its replacement.
func (p *podState) finishRunnerImage(image string, now time.Time) {
	if p.specImage == "" || p.specImage == image {
		return
	}
	p.specImage = image
	running := p.runner.State.Running
	if running == nil || cmp.Or(p.runner.Image, p.version.image) == image {
		return
	}
	at := metav1.NewTime(now)
	p.runner.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		StartedAt: running.StartedAt, FinishedAt: at,
	}}
	p.runner.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at}}
	p.runner.Image = image
	p.runner.RestartCount++
}

func (d *driver) patchPodAnnotations(ctx context.Context, pod *corev1.Pod, p podState, hash string) error {
	before := pod.DeepCopy()
	for i := range pod.Spec.Containers {
		runner := &pod.Spec.Containers[i]
		if runner.Name == d.runnerContainerName() && runner.Image != p.version.image {
			runner.Image = p.version.image
			pod.Generation++
			break
		}
	}
	pod.Labels[query.LabelRevisionHash] = hash
	// Template edits preserve the pod's placement and image transition records.
	reserved := map[string]struct{}{constants.InferenceServiceInPlaceImageTransitionAnnotationKey: {}, query.AnnotationGangPlacementKey: {}}
	prior := v1beta1convert.StripExcludedAnnotations(p.patchFrom.metadata(), reserved)
	next := v1beta1convert.StripExcludedAnnotations(p.version.metadata(), reserved)
	pod.Annotations = revision.ComposeMeta(&pod.ObjectMeta, prior, next).Annotations
	return d.cluster.cli.Patch(ctx, pod, client.StrategicMergeFrom(before, client.MergeFromWithOptimisticLock{}))
}
