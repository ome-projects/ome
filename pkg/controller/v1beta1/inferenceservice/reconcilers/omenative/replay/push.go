package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	apiEquality "k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// RevisionWithAnnotations stages one operator push in a single service
// write: one Component's runner with the annotation patches of one or
// more Components, so the generation moves once.
const RevisionWithAnnotations = "spec.revisionWithAnnotations"

func validateRevisionWithAnnotations(ev TimelineEvent) error {
	if ev.Variant != "" {
		return fmt.Errorf("replay: %s takes no variant", ev.ID)
	}
	if ev.Args.Component == "" {
		return fmt.Errorf("replay: %s needs the component whose runner the push carries", ev.ID)
	}
	if ev.Args.Image == "" && ev.Args.Env == nil && !ev.Args.ClearImage {
		return fmt.Errorf("replay: %s needs the runner it carries: an image, an env, or an explicit null to take the image override away", ev.ID)
	}
	if ev.Args.Image != "" && ev.Args.ClearImage {
		return fmt.Errorf("replay: %s names an image and an explicit null together", ev.ID)
	}
	if len(ev.Args.Annotations) == 0 {
		return fmt.Errorf("replay: %s needs an annotation patch for at least one service component", ev.ID)
	}
	return nil
}

// A grouped push writes the runner and annotation patches together before the components request their revisions.
func applyRevisionWithAnnotations(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	if err := validateRevisionWithAnnotations(event); err != nil {
		return "", err
	}
	push, err := d.stageRevisionPush(event)
	if err != nil {
		return "", err
	}
	return d.writeRevisionPush(ctx, push)
}

type revisionPush struct {
	member             *member
	image              string
	clearImage         bool
	runnerChanged      bool
	annotationNames    []string
	changedAnnotations map[*member]bool
}

// The driver stages the runner first, then checks and saves each component's annotations in name order.
func (d *driver) stageRevisionPush(event TimelineEvent) (revisionPush, error) {
	member, err := requireMember(d, event)
	if err != nil {
		return revisionPush{}, err
	}
	before := d.service.Components[string(member.component)]
	runner, image, err := d.pushedRunner(member, before, event)
	if err != nil {
		return revisionPush{}, err
	}
	d.service.Components[string(member.component)] = runner
	names := slices.Sorted(maps.Keys(event.Args.Annotations))
	changed, err := d.patchPushAnnotations(names, event.Args.Annotations)
	if err != nil {
		return revisionPush{}, err
	}
	runnerChanged := before.Image != runner.Image || !apiEquality.Semantic.DeepEqual(before.Env, runner.Env)
	if !runnerChanged && len(changed) == 0 {
		return revisionPush{}, fmt.Errorf("replay: %s changes neither a runner nor the annotations that define a pod revision", event.ID)
	}
	return revisionPush{
		member:             member,
		image:              image,
		clearImage:         event.Args.ClearImage,
		runnerChanged:      runnerChanged,
		annotationNames:    names,
		changedAnnotations: changed,
	}, nil
}

// The service saves the override while the revision uses the effective image, including one inherited from the runtime.
func (d *driver) pushedRunner(member *member, component ComponentState, event TimelineEvent) (ComponentState, string, error) {
	component.singleRunner = member.hasSinglePodInstances()
	var image string
	if event.Args.ClearImage || event.Args.Image != "" {
		var err error
		image, component.Image, err = pushImage(d, member, event)
		if err != nil {
			return ComponentState{}, "", err
		}
	} else {
		image = d.imageOf(member.component)
	}
	if event.Args.Env != nil {
		component.Env = event.Args.Env
	}
	return component, image, nil
}

// The single service write supplies the metadata for the runner and each other changed component.
func (d *driver) writeRevisionPush(ctx context.Context, push revisionPush) (string, error) {
	isvc, err := d.writeServiceSpec(ctx)
	if err != nil {
		return "", err
	}
	projection, err := d.recordPushedRunner(ctx, isvc, push)
	if err != nil {
		return "", err
	}
	for _, name := range push.annotationNames {
		patched := d.members[v1beta1.ComponentType(name)]
		if patched == push.member || !push.changedAnnotations[patched] {
			continue
		}
		template, err := d.projectionTemplate(isvc, patched.component)
		if err != nil {
			return "", err
		}
		// An annotation edit on a single-pod peer keeps the image that peer already requested.
		if template.WorkerPodSpec == nil {
			template.PodSpec.Containers[0].Image = patched.desired.image
		}
		patched.recordAnnotationTarget(d.versionFromTemplate(patched, patched.desired.protocol, template))
	}
	cleared := ""
	if push.clearImage {
		cleared = " override=removed"
	}
	return fmt.Sprintf("component=%s image=%s%s annotations=%s%s generation=%d", push.member.component, push.image, cleared,
		strings.Join(push.annotationNames, ","), projection, isvc.Generation), nil
}

// The pushed component waits for projection when either its runner or its revision annotations change.
func (d *driver) recordPushedRunner(ctx context.Context, isvc *v1beta1.InferenceService, push revisionPush) (string, error) {
	member := push.member
	if !push.runnerChanged && !push.changedAnnotations[member] {
		return "", nil
	}
	member.templateEdited = member.templateEdited || push.changedAnnotations[member]
	runner, err := d.requestedRunnerVersion(isvc, member, push.image, d.service.protocol())
	if err != nil {
		return "", err
	}
	return d.recordRunnerTarget(ctx, member, runner, true)
}

// A repeated annotation leaves the component on the revision its replica already received.
func (d *driver) patchPushAnnotations(names []string, patches map[string]map[string]*string) (map[*member]bool, error) {
	changed := make(map[*member]bool)
	for _, name := range names {
		m, err := d.member(name)
		if err != nil {
			return nil, err
		}
		cs := d.service.Components[name]
		next := patchAnnotations(maps.Clone(cs.Annotations), patches[name])
		if err := d.checkRollingAnnotations(m, next); err != nil {
			return nil, err
		}
		if !maps.Equal(revisionAnnotationsOf(cs.Annotations), revisionAnnotationsOf(next)) {
			changed[m] = true
		}
		cs.Annotations = next
		d.service.Components[name] = cs
	}
	return changed, nil
}

// A null image removes the service override. The replica then takes its image from the runtime.
func pushImage(d *driver, m *member, ev TimelineEvent) (image, override string, err error) {
	if ev.Args.ClearImage && ev.Args.Image != "" {
		return "", "", fmt.Errorf("replay: event %s names an image and an explicit null together", ev.Key())
	}
	if ev.Args.ClearImage && d.runtime == nil {
		return "", "", fmt.Errorf("replay: %s: the service names no runtime to render the template once the override is gone; declare initial.service.runtime", ev.Key())
	}
	if ev.Args.ClearImage {
		image := d.runtime.rendered(m.component)
		if image == "" {
			return "", "", fmt.Errorf("replay: %s: the runtime has no %s runner to supply its image", ev.Key(), m.component)
		}
		return image, "", nil
	}
	image, err = requireImage(ev)
	return image, image, err
}

// recordRunnerTarget records a pushed runner template as the member's new
// target. A push the replica has not projected yet stays pending until
// the replica's own spec carries that template, as an annotation edit does.
func (d *driver) recordRunnerTarget(ctx context.Context, m *member, desired *memberVersion, waitForProjection bool) (string, error) {
	m.desired = desired
	if d.runtime != nil && d.runtime.drifted() {
		m.pendingTarget = m.desired
		return " projection=after-sync", nil
	}
	if waitForProjection {
		m.pendingTarget = m.desired
		return " projection=after-projection", nil
	}
	m.pendingTarget = nil
	m.retarget(m.desired)
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	m.retargetCreateAttempts(m.desired, d.stepStableVersion(m, ir, m.desired))
	m.retargetUnservedUpdateAttempts(m.desired)
	return "", nil
}

// recordAnnotationTarget records an annotation-pushed template: the member
// names its new revision after the service projects the edit.
func (m *member) recordAnnotationTarget(next *memberVersion) bool {
	if next == m.desired {
		return false
	}
	m.desired = next
	m.pendingTarget = m.desired
	m.templateEdited = true
	return true
}

// A write can repeat a component's existing settings while changing another component.
func (d *driver) revisionWriteObserver(event string) func() {
	if d.opts.ObserveRevisionWrite == nil || (event != "spec.revision" && event != TemplateAnnotations && event != RevisionWithAnnotations) {
		return nil
	}
	components := d.declaredComponents()
	before := make([]*memberVersion, len(components))
	for i, c := range components {
		before[i] = d.members[c].desired
	}
	return func() {
		var changed []v1beta1.ComponentType
		for i, c := range components {
			if before[i] != d.members[c].desired {
				changed = append(changed, c)
			}
		}
		d.opts.ObserveRevisionWrite(changed)
	}
}
