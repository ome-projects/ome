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
	return v != nil && projectedImage(ir) == v.image && v.workerProjectedOn(ir) &&
		slices.Equal(ir.Spec.Runners[0].Template.Spec.Containers[0].Args, v.args) &&
		ptr.Deref(ir.Spec.PairingProtocol, "") == v.protocol &&
		maps.Equal(revisionAnnotationsOf(ir.Spec.Runners[0].Template.Annotations), v.annotations) &&
		equality.Semantic.DeepEqual(ir.Spec.Runners[0].Template.Spec.Containers[0].Env, v.env) &&
		equality.Semantic.DeepEqual(ir.Spec.Runners[0].Template.Spec.Containers[0].ReadinessProbe, v.probes.primary)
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

func (m *member) versionForRunners(primary, worker corev1.Container, protocol string, cs ComponentState) *memberVersion {
	if role, _ := v1beta1.RoleOf(m.component); !role.Pairs {
		protocol = ""
	}
	annotations := revisionAnnotationsOf(cs.Annotations)
	for _, v := range m.versions {
		if v.protocol == protocol && maps.Equal(v.annotations, annotations) && v.sameRunner(primary.Image, primary.Env, primary.Args) &&
			slices.Equal(v.workerArgs, worker.Args) && v.workerImage == worker.Image && equality.Semantic.DeepEqual(v.workerEnv, worker.Env) &&
			equality.Semantic.DeepEqual(v.readinessProbe, cs.readinessProbe) && v.probes.equal(cs.probes) {
			return v
		}
	}
	v := &memberVersion{
		image: primary.Image, env: slices.Clone(primary.Env), args: slices.Clone(primary.Args),
		workerImage: worker.Image, workerEnv: slices.Clone(worker.Env), workerArgs: slices.Clone(worker.Args),
		protocol: protocol, annotations: maps.Clone(annotations),
	}
	v.readinessProbe = cs.readinessProbe.DeepCopy()
	v.probes = cs.probes
	m.versions = append(m.versions, v)
	return v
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

func applyPairingProtocol(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validateProtocolEvent(ev); err != nil {
		return "", err
	}
	live, err := d.liveService(ctx)
	if err != nil {
		return "", err
	}
	next := live.DeepCopy()
	if next.Spec.Rollout == nil {
		next.Spec.Rollout = &v1beta1.RolloutSpec{}
	}
	next.Spec.Rollout.PairingProtocol = nil
	if ev.Args.Protocol != "" {
		next.Spec.Rollout.PairingProtocol = ptr.To(ev.Args.Protocol)
	}
	if err := validation.ValidatePairingProtocolUpdate(&live.Spec, &next.Spec); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	if err := validation.ValidateRolloutOrderingEnforcedUpdate(&live.Spec, &next.Spec); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	for name, patch := range ev.Args.Annotations {
		m, err := d.member(name)
		if err != nil {
			return "", err
		}
		ext := v1beta1.SpecOf(&next.Spec, m.component).Extension
		ext.Annotations = patchAnnotations(ext.Annotations, patch)
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, next) }); err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	d.service.PairingProtocol = next.Spec.Rollout.PairingProtocol
	d.service.hasRollout = true
	for _, c := range d.declaredComponents() {
		cs := d.service.Components[string(c)]
		cs.Annotations = v1beta1.SpecOf(&next.Spec, c).Extension.Annotations
		d.service.Components[string(c)] = cs
	}
	if err := d.followPairingProtocol(next); err != nil {
		return "", err
	}
	return fmt.Sprintf("protocol=%q generation=%d", ev.Args.Protocol, next.Generation), nil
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
