package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	kvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
)

// PairingProtocolPatch carries a service edit as seen by this component.
// A null protocol clears the field. A null annotation deletes that key.
type PairingProtocolPatch struct {
	Protocol    *string                       `json:"protocol"`
	Annotations map[string]map[string]*string `json:"annotations,omitempty"`
}

func validateProtocolEvent(ev TimelineEvent) error {
	if ev.Variant != "" {
		return fmt.Errorf("replay: %s takes no variant", ev.ID)
	}
	if ev.Args.Pairing == nil {
		return fmt.Errorf("replay: %s needs a protocol token or an explicit null to clear the field", ev.ID)
	}
	return validateProtocolToken(ev.Args.Pairing.Protocol)
}

func validateProtocolToken(token *string) error {
	if token == nil {
		return nil
	}
	if *token == "" {
		return fmt.Errorf("replay: use an explicit null to clear the pairing protocol")
	}
	if problems := kvalidation.IsValidLabelValue(*token); len(problems) != 0 {
		return fmt.Errorf("replay: the protocol must fit a Kubernetes label value: %s", strings.Join(problems, ", "))
	}
	return nil
}

// A role that does not pair can still receive edits to its own annotations.
func (d *driver) projectedProtocol(patch PairingProtocolPatch) (*string, error) {
	role, _ := v1beta1.RoleOf(v1beta1.ComponentType(d.opts.Component))
	if !role.Pairs {
		if _, ok := patch.Annotations[string(role.Type)]; ok {
			return nil, nil
		}
		return nil, fmt.Errorf("the service does not project a pairing protocol onto %q", d.opts.Component)
	}
	if patch.setsNewProtocolWithEncoder(role.Type, d.spec.PairingProtocol) {
		return nil, fmt.Errorf("a service with an encoder can only keep or clear its protocol")
	}
	return patch.Protocol, nil
}

// Encoder annotations identify a service with an encoder even during an edit to another component.
func (patch PairingProtocolPatch) setsNewProtocolWithEncoder(component v1beta1.ComponentType, current *string) bool {
	_, editsEncoder := patch.Annotations[string(v1beta1.EncoderComponent)]
	if component != v1beta1.EncoderComponent && !editsEncoder {
		return false
	}
	return patch.Protocol != nil && !ptr.Equal(patch.Protocol, current)
}

// A protocol edit must pass all checks before the replay writes the replica.
func applyPairingProtocol(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validateProtocolEvent(ev); err != nil {
		return "", err
	}
	patch := ev.Args.Pairing
	token, err := d.projectedProtocol(*patch)
	if err != nil {
		return "", fmt.Errorf("replay: %s: %w", ev.ID, err)
	}
	if d.ownerGone {
		return "", fmt.Errorf("replay: %s: the projected replica was deleted", ev.ID)
	}
	if err := patch.validateAnnotationRoles(ev.ID); err != nil {
		return "", err
	}
	if err := d.writePairingProtocol(ctx, *patch, token); err != nil {
		return "", err
	}
	return fmt.Sprintf("protocol=%q generation=%d", ptr.Deref(token, ""), d.owner.Generation), nil
}

// Checking roles in name order makes the first unknown component in the error deterministic.
func (patch PairingProtocolPatch) validateAnnotationRoles(event string) error {
	for _, component := range slices.Sorted(maps.Keys(patch.Annotations)) {
		if _, ok := v1beta1.RoleOf(v1beta1.ComponentType(component)); !ok {
			return fmt.Errorf("replay: %s: no component role %q can receive template annotations", event, component)
		}
	}
	return nil
}

// A changed replica gets one write. The driver updates its own templates after that write succeeds.
func (d *driver) writePairingProtocol(ctx context.Context, patch PairingProtocolPatch, token *string) error {
	annotations := d.spec.PodAnnotations
	changes, editAnnotations := patch.Annotations[string(d.opts.Component)]
	if editAnnotations {
		annotations = mergeProtocolAnnotations(annotations, changes)
	}
	if ptr.Equal(d.spec.PairingProtocol, token) && maps.Equal(d.spec.PodAnnotations, annotations) {
		return nil
	}
	err := d.writeOwnerSpec(ctx, func(spec *v1beta1.InferenceReplicaSpec) {
		spec.PairingProtocol = token
		if editAnnotations {
			patchRunnerAnnotations(spec.Runners, changes)
		}
	})
	if err != nil {
		return err
	}
	if editAnnotations {
		patchRunnerAnnotations(d.runtimeRunners, changes)
	}
	d.spec.PairingProtocol = token
	d.spec.PodAnnotations = annotations
	return nil
}

func patchRunnerAnnotations(runners []v1beta1.Runner, changes map[string]*string) {
	for i := range runners {
		meta := &runners[i].Template.ObjectMeta
		meta.Annotations = mergeProtocolAnnotations(meta.Annotations, changes)
	}
}

func mergeProtocolAnnotations(current map[string]string, patch map[string]*string) map[string]string {
	if patch == nil {
		return nil
	}
	updated := maps.Clone(current)
	if updated == nil {
		updated = make(map[string]string)
	}
	for key, value := range patch {
		if value == nil {
			delete(updated, key)
		} else {
			updated[key] = *value
		}
	}
	return updated
}

// A revision name selects its template immediately. An image must identify exactly one stored revision.
func (d *driver) rollbackTarget(ctx context.Context, nameOrImage string) (*appsv1.ControllerRevision, string, error) {
	var history appsv1.ControllerRevisionList
	if err := d.cli.List(ctx, &history, client.InNamespace(d.opts.Namespace), client.MatchingLabels(d.selectorLabels())); err != nil {
		return nil, "", err
	}
	var imageMatches []*appsv1.ControllerRevision
	for i := range history.Items {
		stored := &history.Items[i]
		image, err := rollbackRunnerImage(stored)
		if err != nil {
			return nil, "", err
		}
		if stored.Name == nameOrImage {
			return stored, image, nil
		}
		if image == nameOrImage {
			imageMatches = append(imageMatches, stored)
		}
	}
	switch len(imageMatches) {
	case 0:
		return nil, "", fmt.Errorf("replay: no stored revision has name or image %q", nameOrImage)
	case 1:
		return imageMatches[0], nameOrImage, nil
	default:
		return nil, "", fmt.Errorf("replay: multiple stored revisions run image %q. Use the ControllerRevision name to roll back", nameOrImage)
	}
}

// Rollback reads the image from the first container, even when the event names the revision.
func rollbackRunnerImage(stored *appsv1.ControllerRevision) (string, error) {
	payload, err := revision.PayloadFromControllerRevision(stored)
	if err != nil {
		return "", err
	}
	if payload == nil || payload.PodSpec == nil || len(payload.PodSpec.Containers) == 0 {
		return "", fmt.Errorf("replay: rollback revision %s carries no runner image", stored.Name)
	}
	return payload.PodSpec.Containers[0].Image, nil
}
