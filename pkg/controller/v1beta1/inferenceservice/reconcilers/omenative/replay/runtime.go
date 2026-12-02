package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/runtimerevision"
)

// defaultRuntimeName is the fixture name of the ClusterServingRuntime a
// scenario declares without naming it, like the service name.
const defaultRuntimeName = "runtime-a"

// The service renders each role from the live runtime or its recorded revision.
type runtimeFixture struct {
	name           string
	schedulerName  string
	autoSync       *bool
	live, recorded map[v1beta1.ComponentType]corev1.Container
	// syncs counts the ome.io/runtime-sync values the scenario wrote, for a
	// sync event that names none.
	syncs int
}

func newRuntimeFixture(state *RuntimeState) *runtimeFixture {
	r := &runtimeFixture{
		name:          state.Name,
		schedulerName: state.SchedulerName,
		autoSync:      state.AutoSync,
		live:          make(map[v1beta1.ComponentType]corev1.Container),
		recorded:      make(map[v1beta1.ComponentType]corev1.Container),
	}
	if r.name == "" {
		r.name = defaultRuntimeName
	}
	for _, c := range state.pieces() {
		runner := corev1.Container{Name: string(c), Image: state.Image, Env: state.Env, Args: state.Args, ReadinessProbe: state.ReadinessProbe}
		r.live[c] = *runner.DeepCopy()
		r.recorded[c] = *runner.DeepCopy()
	}
	return r
}

// follows reports a service that renders the live runtime on every pass:
// spec.runtime.autoSync unset or true.
func (r *runtimeFixture) follows() bool {
	return r.autoSync == nil || *r.autoSync
}

// rendered is the image a piece renders for the service: the live one when
// the service follows the live runtime, else the recorded revision's.
func (r *runtimeFixture) rendered(c v1beta1.ComponentType) string {
	return r.runner(c).Image
}

func (r *runtimeFixture) runner(c v1beta1.ComponentType) corev1.Container {
	if r.follows() {
		return r.live[c]
	}
	return r.recorded[c]
}

// An image expression can read the generation or resource version assigned to the rollback.
// Try the service write in a separate store before deciding which runners can inherit it.
func (d *driver) rollbackRuntimeImage(ctx context.Context, component v1beta1.ComponentType, cs ComponentState, protocol string) (string, error) {
	image := d.runtime.rendered(component)
	if !strings.Contains(image, "{{") {
		return image, nil
	}
	next, err := d.previewRollbackService(ctx, component, cs, protocol)
	if err != nil {
		return "", err
	}
	runner := corev1.Container{Image: image}
	if err := isvcutils.ReplacePlaceholders(&runner, next.ObjectMeta); err != nil {
		return "", fmt.Errorf("replay: render the runtime image for %s: %w", component, err)
	}
	return runner.Image, nil
}

func (d *driver) previewRollbackService(ctx context.Context, component v1beta1.ComponentType, cs ComponentState, protocol string) (*v1beta1.InferenceService, error) {
	isvc, err := d.liveService(ctx)
	if err != nil {
		return nil, err
	}
	preview := *d
	preview.cluster = &cluster{scheme: d.cluster.scheme, clock: d.clock}
	preview.cluster.cli = preview.cluster.clientWith(isvc)
	preview.service.Components = maps.Clone(d.service.Components)
	preview.service.Components[string(component)] = cs
	if protocol != "" {
		preview.service.PairingProtocol = &protocol
	}
	return preview.writeServiceSpec(ctx)
}

// A service rollback can restore only the variables its runners will receive from the live runtime and service.
func (d *driver) checkRollbackEnvironment(ctx context.Context, m *member, cs ComponentState, protocol string) error {
	if d.runtime == nil || d.runtime.runner(m.component).Env == nil {
		return nil
	}
	next, err := d.previewRollbackService(ctx, m.component, cs, protocol)
	if err != nil {
		return err
	}
	tmpl, err := d.projectionTemplate(next, m.component)
	if err != nil {
		return err
	}
	primaryMatches := equality.Semantic.DeepEqual(tmpl.PodSpec.Containers[0].Env, m.current.env)
	workerMatches := tmpl.WorkerPodSpec == nil || equality.Semantic.DeepEqual(tmpl.WorkerPodSpec.Containers[0].Env, m.current.workerEnv)
	if !primaryMatches || !workerMatches {
		return fmt.Errorf("replay: restore the earlier %s environment with a runtime edit", m.component)
	}
	return nil
}

func (r *runtimeFixture) hasRunnerFields(c v1beta1.ComponentType) bool {
	if r == nil {
		return false
	}
	runner := r.runner(c)
	return runner.Env != nil || runner.Args != nil
}

func (r *runtimeFixture) drifted() bool {
	return !r.follows() && !equality.Semantic.DeepEqual(r.live, r.recorded)
}

func (r *runtimeFixture) hash(runners map[v1beta1.ComponentType]corev1.Container) (string, error) {
	spec := &v1beta1.ServingRuntimeSpec{}
	spec.SchedulerName = r.schedulerName
	for _, c := range v1beta1.RoleTypes() {
		if runner, ok := runners[c]; ok {
			spec.Containers = append(spec.Containers, runner)
		}
	}
	_, short, err := runtimerevision.Hash(spec)
	if err != nil {
		return "", fmt.Errorf("replay: hash the runtime spec: %w", err)
	}
	return short, nil
}

// recordedRevision names the ControllerRevision the service renders while it
// does not follow the live runtime, as the engine names it.
func (r *runtimeFixture) recordedRevision() (string, error) {
	short, err := r.hash(r.recorded)
	if err != nil {
		return "", err
	}
	return runtimerevision.Name(runtimerevision.KindClusterServingRuntime, "", r.name, short), nil
}

// identity renders the recorded revision and the live hash for a trace
// line: the two the controller compares for a recorded runtime revision.
func (r *runtimeFixture) identity() (string, error) {
	live, err := r.hash(r.live)
	if err != nil {
		return "", err
	}
	if r.follows() {
		return "live=" + live, nil
	}
	recorded, err := r.recordedRevision()
	if err != nil {
		return "", err
	}
	return "recorded=" + recorded + " live=" + live, nil
}

// A runtime patch replaces only the fields the operator supplied.
func (r *runtimeFixture) edit(pieces []v1beta1.ComponentType, args EventArgs) bool {
	changed := false
	for _, c := range pieces {
		before := r.live[c]
		after := before
		if args.Image != "" {
			after.Image = args.Image
		}
		if args.Env != nil {
			after.Env = slices.Clone(args.Env)
		}
		if args.RunnerArgs != nil {
			after.Args = slices.Clone(args.RunnerArgs)
		}
		if !equality.Semantic.DeepEqual(before, after) {
			r.live[c] = after
			changed = true
		}
	}
	return changed
}

// The observer sees the live write even when the service still renders its recorded runtime revision.
func (d *driver) writeRuntimeRunners(pieces []v1beta1.ComponentType, args EventArgs) (map[v1beta1.ComponentType]corev1.Container, bool) {
	previous := maps.Clone(d.runtime.live)
	changed := d.runtime.edit(pieces, args)
	if changed && d.opts.ObserveRuntimeEdit != nil {
		d.opts.ObserveRuntimeEdit(previous, maps.Clone(d.runtime.live))
	}
	return previous, changed
}

// Keep the order in which the kubelet expands references to other variables.
func renderEnv(env []corev1.EnvVar) string {
	parts := make([]string, 0, len(env))
	for _, v := range env {
		value := v.Value
		if v.ValueFrom != nil {
			value = v.ValueFrom.String()
		}
		parts = append(parts, v.Name+":"+value)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// requireRuntime is the runtime a runtime event edits; a service that
// names none has nothing the event could reach.
func requireRuntime(d *driver, ev TimelineEvent) (*runtimeFixture, error) {
	if d.runtime == nil {
		return nil, fmt.Errorf("replay: %s: the service names no runtime; declare initial.service.runtime", ev.Key())
	}
	return d.runtime, nil
}

// The trace distinguishes an explicit selection from an edit of the whole runtime.
func piecesValue(ev TimelineEvent) string {
	if ev.Args.Components != nil {
		return componentList(ev.Args.Components)
	}
	if ev.Args.Component == "" {
		return "all"
	}
	return ev.Args.Component
}

func componentList(components []v1beta1.ComponentType) string {
	names := make([]string, 0, len(components))
	for _, c := range components {
		names = append(names, string(c))
	}
	sort.Strings(names)
	return "[" + strings.Join(names, " ") + "]"
}

// rendersRuntime reports a Component whose template is the runtime's
// piece: the service declares no image of its own for it.
func (d *driver) rendersRuntime(c v1beta1.ComponentType) bool {
	cs, ok := d.service.Components[string(c)]
	return ok && cs.Image == "" && d.runtime != nil
}

// Each runner follows its own image source. The replica records a runtime
// edit after the service controller projects the new template.
func (d *driver) followRuntime(isvc *v1beta1.InferenceService, previous map[v1beta1.ComponentType]corev1.Container) ([]v1beta1.ComponentType, error) {
	var moved []v1beta1.ComponentType
	for _, c := range d.components() {
		m := d.members[c]
		want := d.runtime.runner(c)
		if equality.Semantic.DeepEqual(previous[c], want) {
			continue
		}
		if !d.rendersRuntime(c) && !m.workerFromRuntime && !d.runtime.hasRunnerFields(c) {
			continue
		}
		if m.workerFromRuntime {
			m.workerImage = want.Image
		}
		next, err := d.requestedRunnerVersion(isvc, m, d.imageOf(c), d.service.protocol())
		if err != nil {
			return nil, err
		}
		if next == m.desired {
			continue
		}
		m.desired, m.pendingTarget = next, next
		moved = append(moved, c)
	}
	return moved, nil
}

// applyTargetChangeOrRuntimeEdit is replica.targetBumped: the spec variant
// is a push of the service's own template, the runtime variant an edit of
// the runtime the service follows.
func applyTargetChangeOrRuntimeEdit(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant == "runtime" {
		return applyRuntimeEdit(ctx, d, ev)
	}
	if ev.Args.Components != nil {
		return "", fmt.Errorf("replay: %s: components selects runners on a runtime edit", ev.Key())
	}
	if ev.Args.RunnerArgs != nil {
		return "", fmt.Errorf("replay: %s: args edits the runtime runner", ev.Key())
	}
	return applyTargetChange(ctx, d, ev)
}

// A live runtime edit projects the changed runners without writing the service spec.
func applyRuntimeEdit(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	r, err := requireRuntime(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.ClearImage || (ev.Args.Image == "" && ev.Args.Env == nil && ev.Args.RunnerArgs == nil) {
		return "", fmt.Errorf("replay: %s needs an image, env or args", ev.Key())
	}
	if ev.Args.Protocol != "" {
		return "", fmt.Errorf("replay: %s: a pairing protocol is spec.rollout.pairingProtocol, a field of the service; stage it with spec.revision", ev.Key())
	}
	if !r.follows() {
		return "", fmt.Errorf("replay: %s: the service renders a recorded revision of %s (spec.runtime.autoSync false); a live edit is runtime.drifted", ev.Key(), r.name)
	}
	pieces, err := r.runtimePieces(ev)
	if err != nil {
		return "", err
	}
	previous, changed := d.writeRuntimeRunners(pieces, ev.Args)
	if !changed {
		return "", fmt.Errorf("replay: %s: %s already renders the requested fields on %s: an edit that changes no template is a resync", ev.Key(), r.name, componentList(pieces))
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	templates, err := d.followRuntime(isvc, previous)
	if err != nil {
		return "", err
	}
	if ev.Args.Components == nil && len(templates) == 0 && (ev.Args.Env != nil || ev.Args.RunnerArgs != nil) {
		return "", fmt.Errorf("replay: %s: every service runner kept its template: an edit that changes no template is a resync", ev.Key())
	}
	detail := fmt.Sprintf("pieces=%s templates=%s", piecesValue(ev), componentList(templates))
	if ev.Args.Image != "" {
		detail = "image=" + ev.Args.Image + " " + detail
	}
	if ev.Args.RunnerArgs != nil {
		detail += fmt.Sprintf(" args=%q", ev.Args.RunnerArgs)
	}
	if ev.Args.Env != nil {
		detail += " env=" + renderEnv(ev.Args.Env)
	}
	return fmt.Sprintf("%s generation=%d", detail, isvc.Generation), nil
}

// applyRuntimeDrift edits the live runtime of a service that renders a
// recorded revision of it: the live hash moves off the recorded one and
// no template changes. While the two differ the driver runs no pass, as
// the controller ends its pass before the rollout stages.
func applyRuntimeDrift(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	r, err := requireRuntime(d, ev)
	if err != nil {
		return "", err
	}
	image, err := requireImage(ev)
	if err != nil {
		return "", err
	}
	if r.follows() {
		return "", fmt.Errorf("replay: %s: the service follows the live runtime %s (spec.runtime.autoSync true); a live edit rolls it: stage replica.targetBumped[runtime]", ev.Key(), r.name)
	}
	pieces, err := r.runtimePieces(ev)
	if err != nil {
		return "", err
	}
	if _, changed := d.writeRuntimeRunners(pieces, ev.Args); !changed {
		return "", fmt.Errorf("replay: %s: the live %s already renders %s on %s; an edit that moves no hash is a resync", ev.Key(), r.name, image, componentList(pieces))
	}
	identity, err := r.identity()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("image=%s pieces=%s %s", image, piecesValue(ev), identity), nil
}

// applyRuntimeSync is the operator accepting a drift: a new
// ome.io/runtime-sync value advances the recorded revision to the live
// spec, or spec.runtime.autoSync is set true and the service follows the
// live runtime from then on. Either way the Components that render the
// runtime get the live template.
func applyRuntimeSync(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	r, err := requireRuntime(d, ev)
	if err != nil {
		return "", err
	}
	if !r.drifted() {
		return "", fmt.Errorf("replay: %s: the live %s matches the revision the service renders; there is nothing to sync", ev.Key(), r.name)
	}
	previous := maps.Clone(r.recorded)
	var detail string
	switch ev.Variant {
	case "annotation":
		value := ev.Args.Value
		if value == "" {
			r.syncs++
			value = strconv.Itoa(r.syncs)
		}
		if err := d.setAnnotation(ctx, constants.RuntimeSyncAnnotationKey, value); err != nil {
			return "", err
		}
		for c, runner := range r.live {
			r.recorded[c] = *runner.DeepCopy()
		}
		recorded, err := r.recordedRevision()
		if err != nil {
			return "", err
		}
		detail = fmt.Sprintf("%s=%s recorded=%s", constants.RuntimeSyncAnnotationKey, value, recorded)
	case "autoSync":
		follows := true
		r.autoSync = &follows
		generation, err := d.writeSpec(ctx)
		if err != nil {
			return "", err
		}
		detail = fmt.Sprintf("spec.runtime.autoSync=true generation=%d", generation)
	default:
		return "", fmt.Errorf("replay: %s: the variant is annotation or autoSync", ev.Key())
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	templates, err := d.followRuntime(isvc, previous)
	if err != nil {
		return "", err
	}
	return detail + " templates=" + componentList(templates), nil
}

// applyRuntimeEditRefused is an edit of the runtime the admission webhook
// refused: the live runtime keeps its spec, nothing is rendered again and
// nothing reaches the service. The reason is the webhook's answer, a claim
// the scenario makes.
func applyRuntimeEditRefused(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	r, err := requireRuntime(d, ev)
	if err != nil {
		return "", err
	}
	image, err := requireImage(ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Reason == "" {
		return "", fmt.Errorf("replay: %s needs the reason the webhook refused the edit with", ev.Key())
	}
	if _, err := r.runtimePieces(ev); err != nil {
		return "", err
	}
	identity, err := r.identity()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("image=%s pieces=%s reason=%s %s", image, piecesValue(ev), ev.Args.Reason, identity), nil
}

// skipDriftedPass stands in for the controller's pass over a service whose
// live runtime differs from the recorded runtime revision it renders: the
// controller writes RuntimeDrifted and ends the pass before the run layer,
// the projection, the canary dispatch and the coordination pass run, so
// none of them runs here either and the tick records why.
func (d *driver) skipDriftedPass() error {
	identity, err := d.runtime.identity()
	if err != nil {
		return err
	}
	d.tickRun = RunView{}
	d.trace.line("pass skipped reason=%s %s", constants.RuntimeDriftedConditionType, identity)
	return nil
}
