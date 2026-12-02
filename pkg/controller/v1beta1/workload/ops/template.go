package ops

import (
	"context"
	"fmt"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// podTemplate is what one pod set is rendered from, paired with the
// revision its pods are stamped with. A pod set renders exactly the
// revision it stamps: the label routes it, counts it and drains it as
// that revision, so the content must be that revision's. Only the
// constructors below build the pair, so no caller can stamp one revision
// while rendering another.
type podTemplate struct {
	returnToDomain  time.Duration
	revision        query.RevisionID
	podSpec         *corev1.PodSpec
	workerPodSpec   *corev1.PodSpec
	meta            *metav1.ObjectMeta
	pairingProtocol string
	// refusal is what a permanent apiserver refusal of a pod rendered from
	// this template means for the attempt that creates it. The zero value
	// ends the attempt and charges the revision; a repair rebuilding the
	// revision the Instance already ran sets refusalIsTheRepairsToRetry.
	refusal refusedCreateReading
}

// rebuildExclusions applies moves in order and skips a move that would remove a member's last eligible node.
func (t podTemplate) rebuildExclusions(ctx context.Context, nodes client.Reader, inst workload.InstancePlan) ([]workload.NodeExclusion, error) {
	exclusions := inst.ExcludedNodes
	if !slices.ContainsFunc(exclusions, func(e workload.NodeExclusion) bool { return e.EveryRevision }) {
		return exclusions, nil
	}
	avoidHosts := excludedRevisionHostnames(exclusions, t.revision)
	hasWorker := slices.ContainsFunc(inst.Runners, func(runner workload.RunnerPlan) bool {
		return runner.Name == workload.RunnerWorker && runner.Size > 0
	})
	choices, err := t.memberNodeChoices(ctx, nodes, hasWorker, avoidHosts)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(slices.Clone(exclusions), func(exclusion workload.NodeExclusion) bool {
		return exclusion.EveryRevision && !excludeMoveNode(choices, exclusion.Node)
	}), nil
}

// excludedRevisionHostnames collects the hostnames ruled out by relocations for this revision.
func excludedRevisionHostnames(exclusions []workload.NodeExclusion, revision query.RevisionID) sets.Set[string] {
	hostnames := sets.New[string]()
	for _, exclusion := range exclusions {
		if !exclusion.EveryRevision && exclusionBindsRevision(exclusion, revision) {
			hostnames.Insert(exclusion.Node)
		}
	}
	return hostnames
}

// excludeMoveNode removes the node from every member's choices unless it is a member's only choice.
func excludeMoveNode(choices []sets.Set[string], node string) bool {
	for _, allowed := range choices {
		if len(allowed) == 1 && allowed.Has(node) {
			return false
		}
	}
	for _, allowed := range choices {
		allowed.Delete(node)
	}
	return true
}

// A manual request names a Kubernetes node. A fixed node or hostname in the template must remain available.
func movePlacementConflicts(spec *corev1.PodSpec, excluded []string) bool {
	if spec == nil || len(excluded) == 0 {
		return false
	}
	if spec.NodeName != "" && slices.Contains(excluded, spec.NodeName) {
		return true
	}
	if hostname := spec.NodeSelector[corev1.LabelHostname]; hostname != "" && slices.Contains(excluded, hostname) {
		return true
	}
	return requiredPlacementConflicts(spec, excluded, true)
}

// desiredTemplate is the Component's current template, stamped with rev.
// A caller stamping another revision renders storedTemplate. An unknown
// identity can describe a legacy pod set, but pod creation requires a
// named revision before it renders any new member.
func desiredTemplate(input workload.ReconcileInput, plan workload.ComponentPlan, rev query.RevisionID) podTemplate {
	return podTemplate{
		revision:        rev,
		podSpec:         input.DesiredSpec.PodSpec,
		workerPodSpec:   input.DesiredSpec.WorkerPodSpec,
		meta:            input.DesiredSpec.PodTemplateObjectMeta,
		pairingProtocol: plan.PairingProtocol,
	}
}

// pinnedTemplate is the template an operation pinned to revision name
// renders: the current template when the pin is the roll target, else
// the pinned revision's stored template. found is false when the pinned
// revision has no ControllerRevision left.
func pinnedTemplate(ctx context.Context, reads client.Reader, input workload.ReconcileInput, plan workload.ComponentPlan, target *appsv1.ControllerRevision, name string) (podTemplate, bool, error) {
	if target != nil && name == target.Name {
		return desiredTemplate(input, plan, query.RevisionOf(target)), true, nil
	}
	return storedTemplate(ctx, reads, input, target, name)
}

// createTemplate is the template a Create attempt pinned to rev renders; an
// attempt naming no revision has an unknown template identity, which the
// create guard rejects. found is false when its ControllerRevision is gone.
func createTemplate(ctx context.Context, reads client.Reader, input workload.ReconcileInput, plan workload.ComponentPlan, target *appsv1.ControllerRevision, rev string) (podTemplate, bool, error) {
	if rev == "" {
		return desiredTemplate(input, plan, query.RevisionID{}), true, nil
	}
	return pinnedTemplate(ctx, reads, input, plan, target, rev)
}

// revisionNamed is the name of the ControllerRevision whose hash a pod's
// revision label carries, composed as the adapter mints it: the owner
// prefix, the Component and the hash.
func revisionNamed(input workload.ReconcileInput, component workload.ComponentType, hash string) string {
	return revision.Name(revision.Key{Namespace: input.Key.Namespace, Name: input.Key.OwnerName + "-" + string(component)}, hash)
}

// storedTemplate is the template the named ControllerRevision records,
// stamped with that revision. target is the roll target: it tells the
// renderer which keys of the current template's metadata belong to a
// revision (see revision.ComposeMeta). found is false when the revision is
// gone; the caller decides what a rebuild with nothing to render from does.
// The roll target is never read through here: the Component's current
// template IS that revision's, and callers with the target in hand go
// through desiredTemplate.
func storedTemplate(ctx context.Context, reads client.Reader, input workload.ReconcileInput, target *appsv1.ControllerRevision, name string) (podTemplate, bool, error) {
	payload, err := loadRevisionPayload(ctx, reads, input.Key.Namespace, name)
	if err != nil {
		return podTemplate{}, false, err
	}
	if payload == nil {
		return podTemplate{}, false, nil
	}
	tmpl, err := templateFromPayload(input, target, name, payload)
	if err != nil {
		return podTemplate{}, false, err
	}
	return tmpl, true, nil
}

// templateFromPayload is storedTemplate for a payload the caller already
// holds. The pairing protocol is revision-owned, so a pod rendered from a
// stored revision carries that revision's protocol, not the current
// spec's.
func templateFromPayload(input workload.ReconcileInput, target *appsv1.ControllerRevision, name string, payload *revision.DataPayload) (podTemplate, error) {
	if payload == nil || payload.PodSpec == nil {
		return podTemplate{}, fmt.Errorf("revision %s records no pod template", name)
	}
	owned, err := revisionOwnedMeta(target)
	if err != nil {
		return podTemplate{}, err
	}
	tmpl := podTemplate{
		revision:      query.RevisionFromName(name),
		podSpec:       payload.PodSpec,
		workerPodSpec: payload.WorkerPodSpec,
		meta:          revision.ComposeMeta(input.DesiredSpec.PodTemplateObjectMeta, owned, payload.PodMeta),
	}
	if payload.PairingProtocol != nil {
		tmpl.pairingProtocol = *payload.PairingProtocol
	}
	return tmpl, nil
}

// revisionOwnedMeta is the pod-template metadata the roll target hashed:
// the labels and annotations of the current template that belong to a
// revision. nil when no target is in hand or it records no metadata, in
// which case no key of the current template is treated as a revision's.
func revisionOwnedMeta(target *appsv1.ControllerRevision) (*metav1.ObjectMeta, error) {
	payload, err := loadControllerRevisionPayload(target)
	if err != nil {
		return nil, fmt.Errorf("roll target %s: %w", target.Name, err)
	}
	if payload == nil {
		return nil, nil
	}
	return payload.PodMeta, nil
}

// announceRevisionGone reports, once per attempt on the row, that a
// rebuild of Instance idx cannot render revision name because its
// ControllerRevision is gone. The rebuild creates nothing: rendering the
// current template under that revision's label would route, count and
// drain one revision while running another. The attempt's own deadline
// bounds the wait.
func announceRevisionGone(ctx context.Context, deps workload.Deps, input workload.ReconcileInput, idx int32, name string) error {
	announced, err := status.Announce(ctx, input, idx, workload.EventReasonRepairRevisionGone)
	if err != nil || !announced {
		return err
	}
	workload.RecordWarning(deps.Recorder, workload.EventTarget(input), workload.EventReasonRepairRevisionGone,
		"OMENative %s cannot rebuild revision %s: its ControllerRevision is gone, so no pod is created from the current template under that revision; the attempt waits for its deadline",
		workload.InstanceKey(input.Key.Component, idx), name)
	return nil
}
