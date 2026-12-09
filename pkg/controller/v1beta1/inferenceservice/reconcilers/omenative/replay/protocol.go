package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/validation"
)

// PairingProtocolEdit stages one service spec write across all pairing roles.
const PairingProtocolEdit = "spec.pairingProtocol"

// A pod keeps the template and pairing protocol of the revision it runs.
type memberVersion struct {
	args, workerArgs []string
	workerImage      string
	workerEnv        []corev1.EnvVar
	image            string
	protocol         string
	annotations      map[string]string
	env              []corev1.EnvVar
	readinessProbe   *corev1.Probe
	probes           runnerProbes
	// A rollback restores the service's runner declaration, including its placeholders.
	declaredRunner *corev1.Container
}

func (v *memberVersion) String() string {
	if v == nil {
		return ""
	}
	return v.image
}

func (v *memberVersion) metadata() *metav1.ObjectMeta {
	return &metav1.ObjectMeta{Annotations: v.annotations}
}

// A replica can publish the new revision once its own spec carries that template.
func (v *memberVersion) projectedOn(ir *v1beta1.InferenceReplica) bool {
	if v == nil || projectedImage(ir) != v.image {
		return false
	}
	if !v.workerProjectedOn(ir) {
		return false
	}
	return v.matchesProjectedTemplate(&ir.Spec.Runners[0].Template, ir.Spec.PairingProtocol)
}

// Publication uses the primary runner's rendered probe and the annotations that identify a revision.
func (version *memberVersion) matchesProjectedTemplate(template *corev1.PodTemplateSpec, protocol *string) bool {
	primary := &template.Spec.Containers[0]
	if !slices.Equal(primary.Args, version.args) || ptr.Deref(protocol, "") != version.protocol {
		return false
	}
	if !maps.Equal(revisionAnnotationsOf(template.Annotations), version.annotations) {
		return false
	}
	return equality.Semantic.DeepEqual(primary.Env, version.env) &&
		equality.Semantic.DeepEqual(primary.ReadinessProbe, version.probes.primary)
}

func (v *memberVersion) sameProbe(other *memberVersion) bool {
	return equality.Semantic.DeepEqual(v.readinessProbe, other.readinessProbe)
}

func (v *memberVersion) sameRunner(image string, env []corev1.EnvVar, args []string) bool {
	return v.image == image && slices.Equal(v.args, args) && equality.Semantic.DeepEqual(v.env, env)
}

func (v *memberVersion) serviceRunner() corev1.Container {
	if v.declaredRunner != nil {
		return *v.declaredRunner
	}
	return corev1.Container{Image: v.image, Env: v.env}
}

// A return to the same template reuses its version, including during a rollback.
func (m *member) version(image, protocol string, cs ComponentState) *memberVersion {
	worker := corev1.Container{Image: m.workerImage, Env: m.workerEnv}
	return m.versionWithWorker(image, protocol, cs, worker).withServiceRunner(cs)
}

// A rollback restores the service's own fields so the runner can still follow its runtime.
func (v *memberVersion) withServiceRunner(cs ComponentState) *memberVersion {
	saved := v.serviceRunner()
	if saved.Image != cs.Image || !equality.Semantic.DeepEqual(saved.Env, cs.Env) {
		v.declaredRunner = &corev1.Container{Image: cs.Image, Env: slices.Clone(cs.Env)}
	}
	return v
}

func (m *member) versionWithWorker(image, protocol string, cs ComponentState, worker corev1.Container) *memberVersion {
	return m.versionForRunners(corev1.Container{Image: image, Env: cs.Env}, worker, protocol, cs)
}

// A member reuses the first version with the same protocol, revision annotations and runner templates.
func (m *member) versionForRunners(primary, worker corev1.Container, protocol string, cs ComponentState) *memberVersion {
	if role, _ := v1beta1.RoleOf(m.component); !role.Pairs {
		protocol = ""
	}
	annotations := revisionAnnotationsOf(cs.Annotations)
	for _, v := range m.versions {
		if v.protocol != protocol || !maps.Equal(v.annotations, annotations) {
			continue
		}
		if v.matchesRunnerTemplates(primary, worker, cs) {
			return v
		}
	}
	v := &memberVersion{
		image: primary.Image, env: slices.Clone(primary.Env), args: slices.Clone(primary.Args),
		workerImage: worker.Image, workerEnv: slices.Clone(worker.Env), workerArgs: slices.Clone(worker.Args),
		protocol: protocol, annotations: maps.Clone(annotations),
		readinessProbe: cs.readinessProbe.DeepCopy(), probes: cs.probes,
	}
	m.versions = append(m.versions, v)
	return v
}

func (version *memberVersion) matchesRunnerTemplates(primary, worker corev1.Container, componentState ComponentState) bool {
	if !version.sameRunner(primary.Image, primary.Env, primary.Args) || !version.sameWorker(worker) {
		return false
	}
	return equality.Semantic.DeepEqual(version.readinessProbe, componentState.readinessProbe) && version.probes.equal(componentState.probes)
}

func (version *memberVersion) sameWorker(worker corev1.Container) bool {
	return slices.Equal(version.workerArgs, worker.Args) && version.workerImage == worker.Image &&
		equality.Semantic.DeepEqual(version.workerEnv, worker.Env)
}

func (s *ServiceState) protocol() string {
	return ptr.Deref(s.PairingProtocol, "")
}

func validateProtocolEvent(ev TimelineEvent) error {
	if ev.Variant != "" {
		return fmt.Errorf("replay: %s takes no variant", ev.ID)
	}
	if ev.Args.Protocol == "" && !ev.Args.ClearProtocol {
		return fmt.Errorf("replay: %s needs a protocol token or an explicit null to clear the field", ev.ID)
	}
	if problems := kvalidation.IsValidLabelValue(ev.Args.Protocol); len(problems) != 0 {
		return fmt.Errorf("replay: %s: the protocol must fit a Kubernetes label value: %s", ev.ID, strings.Join(problems, ", "))
	}
	return nil
}

// A protocol edit writes the service before any member starts following its new template.
func applyPairingProtocol(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validateProtocolEvent(ev); err != nil {
		return "", err
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	next := live.DeepCopy()
	if err := setAndValidatePairingProtocol(&live.Spec, &next.Spec, ev.Args.Protocol); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	if err := d.patchProtocolAnnotations(&next.Spec, ev.Args.Annotations); err != nil {
		return "", err
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, next) }); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	d.rememberProtocolSpec(&next.Spec)
	if err := d.followPairingProtocol(next); err != nil {
		return "", err
	}
	return fmt.Sprintf("protocol=%q generation=%d", ev.Args.Protocol, next.Generation), nil
}

// Admission checks pairing first, then whether the group order can be honored.
func setAndValidatePairingProtocol(live, next *v1beta1.InferenceServiceSpec, protocol string) error {
	if next.Rollout == nil {
		next.Rollout = &v1beta1.RolloutSpec{}
	}
	next.Rollout.PairingProtocol = nil
	if protocol != "" {
		next.Rollout.PairingProtocol = ptr.To(protocol)
	}
	if err := validation.ValidatePairingProtocolUpdate(live, next); err != nil {
		return err
	}
	return validation.ValidateRolloutOrderingEnforcedUpdate(live, next)
}

// Each annotation patch belongs to a component declared by the service.
func (replay *driver) patchProtocolAnnotations(spec *v1beta1.InferenceServiceSpec, patches map[string]map[string]*string) error {
	for name, patch := range patches {
		member, err := replay.member(name)
		if err != nil {
			return err
		}
		extension := v1beta1.SpecOf(spec, member.component).Extension
		extension.Annotations = patchAnnotations(extension.Annotations, patch)
	}
	return nil
}

// A render error must leave every component's saved annotations in step with the stored service.
func (replay *driver) rememberProtocolSpec(spec *v1beta1.InferenceServiceSpec) {
	replay.service.PairingProtocol = spec.Rollout.PairingProtocol
	replay.service.hasRollout = true
	for _, role := range replay.declaredComponents() {
		componentState := replay.service.Components[string(role)]
		componentState.Annotations = v1beta1.SpecOf(spec, role).Extension.Annotations
		replay.service.Components[string(role)] = componentState
	}
}

// A service edit reaches each replica when the projector writes its template.
func (d *driver) followPairingProtocol(isvc *v1beta1.InferenceService) error {
	for _, c := range d.declaredComponents() {
		m := d.members[c]
		v, err := d.requestedRunnerVersion(isvc, m, d.imageOf(c), d.service.protocol())
		if err != nil {
			return err
		}
		if v != m.desired {
			m.desired, m.pendingTarget = v, v
		}
	}
	return nil
}

func patchAnnotations(current map[string]string, patch map[string]*string) map[string]string {
	if patch == nil {
		return nil
	}
	if current == nil {
		current = make(map[string]string)
	}
	for key, value := range patch {
		if value == nil {
			delete(current, key)
		} else {
			current[key] = *value
		}
	}
	return current
}
