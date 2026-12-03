package inferenceservice

import (
	"context"
	"fmt"

	"github.com/pkg/errors"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	knapis "knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/components"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/validation"
)

// A role reports missing and invalid references in its ready condition.
// Warning events report competing claims and refused releases.
const (
	ReasonReplicaRefMissing       = "ReplicaRefMissing"
	ReasonReplicaRefInvalid       = "ReplicaRefInvalid"
	ReasonReplicaRefHeld          = "ReplicaRefHeld"
	ReasonReplicaRefReleaseDenied = "ReplicaRefReleaseDenied"
)

// A service that references standalone replicas uses the shared rollout and routing steps.
// The replica owners supply the pod templates for those roles.
func (p *servicePass) frontReferencedReplicas(ctx context.Context) (bool, error) {
	if !irprojector.ReferencesReplicas(p.isvc) {
		return true, nil
	}
	_, err := runPassSteps(ctx, []passStep{
		p.frontReferencedRoles,
		p.reconcileRolloutRun,
		p.bindCanaryToOpenedRun,
		p.flushRunBoundary,
		p.composeReferencedReplicas,
		p.dispatchCanaryGroups,
		p.releaseUndeclaredUnits,
		p.reconcileCoordination,
		p.flushRequeueingPass,
		p.aggregateReplicaStatus,
		p.reconcileIngress,
		p.reconcileExternalService,
		p.reconcileTraffic,
		p.setURLWhenIngressDisabled,
		p.flushSettledStatus,
	})
	return false, err
}

// Each referenced role gets a stable Service and PodMonitor for its pods.
// The rollout uses the replicas and serving ports found in this pass.
func (p *servicePass) frontReferencedRoles(ctx context.Context) (bool, error) {
	p.resolved = &render.Resolved{Modes: map[v1beta1.ComponentType]constants.DeploymentModeType{}}
	p.ingressDeploymentMode = constants.OMENative
	p.componentRunnerPorts = map[v1beta1.ComponentType][]v1.ContainerPort{}
	p.referenced = map[v1beta1.ComponentType]*v1beta1.InferenceReplica{}
	for _, c := range irprojector.ReferencedRoles(p.isvc) {
		ir, ports, err := p.reconciler.frontReferencedReplica(ctx, p.isvc, p.isvcConfig, p.deployConfig, c)
		if err != nil {
			p.reconciler.Recorder.Event(p.isvc, v1.EventTypeWarning, "ComponentReconcileError", err.Error())
			return false, err
		}
		if ir == nil {
			continue
		}
		p.resolved.Modes[c] = constants.OMENative
		p.componentRunnerPorts[c] = ports
		p.referenced[c] = ir
	}
	return true, nil
}

type replicaWarningKey struct {
	service client.ObjectKey
	role    v1beta1.ComponentType
}

type replicaHolderWarning struct {
	serviceUID types.UID
	replicaUID types.UID
	holder     string
}

// composeReferencedReplicas applies the service's rollout to each replica it holds.
// When the rollout ends, the owner regains control and the running pods keep their protocol.
func (p *servicePass) composeReferencedReplicas(ctx context.Context) (bool, error) {
	holders := irprojector.NewHolderReads(p.reconciler.APIReader)
	for _, c := range irprojector.ReferencedRoles(p.isvc) {
		key := replicaWarningKey{client.ObjectKeyFromObject(p.isvc), c}
		ir := p.referenced[c]
		if ir == nil {
			p.reconciler.heldReplicaHolders.Delete(key)
			continue
		}
		var err error
		if p.isvc.Spec.Rollout != nil {
			err = irprojector.ComposeRolloutControl(ctx, p.reconciler.Client, p.reconciler.APIReader, irprojector.RolloutControl{
				ISVC: p.isvc, Component: c, Replica: ir,
				PartitionFor: func(service *v1beta1.InferenceService) irprojector.PartitionResolver {
					return canary.PartitionResolver(service, p.policies, c)
				},
				Holders: holders,
			})
		} else {
			err = p.releaseReferencedRole(ctx, c, ir)
		}
		var held *irprojector.ComposedByAnotherError
		switch {
		case err == nil:
			p.reconciler.heldReplicaHolders.Delete(key)
		case errors.As(err, &held):
			delete(p.referenced, c)
			warning := replicaHolderWarning{p.isvc.UID, ir.UID, held.Holder}
			if prev, _ := p.reconciler.heldReplicaHolders.Swap(key, warning); prev != warning {
				p.reconciler.Recorder.Event(p.isvc, v1.EventTypeWarning, ReasonReplicaRefHeld, held.Error())
			}
		case apierrors.IsConflict(err), apierrors.IsNotFound(err):
			return p.end(ctrl.Result{Requeue: true}, nil)
		default:
			p.reconciler.Recorder.Event(p.isvc, v1.EventTypeWarning, "ComponentReconcileError", err.Error())
			return false, err
		}
	}
	for _, c := range irprojector.ReferencedRoles(p.isvc) {
		if !p.steersRole(c) {
			cs := p.isvc.Status.Components[c]
			cs.Traffic = nil
			p.isvc.Status.Components[c] = cs
		}
	}
	return true, nil
}

// A service may roll a referenced role only after it has claimed that replica.
func (p *servicePass) steersRole(c v1beta1.ComponentType) bool {
	return !irprojector.ReferencesReplicas(p.isvc) || (p.isvc.Spec.Rollout != nil && p.referenced[c] != nil)
}

// One service may maintain the revision backends without managing a rollout.
// Two services that name the same replica leave the backends to its holder.
func (p *servicePass) releaseReferencedRole(ctx context.Context, c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) error {
	if irprojector.ComposedFieldsHolder(ir) == p.isvc.Name {
		sent, err := irprojector.ReleaseHold(ctx, p.reconciler.Client, p.reconciler.APIReader, ir)
		if err != nil {
			return err
		}
		if !sent {
			return apierrors.NewConflict(v1beta1.Resource("inferenceservices"), p.isvc.Name, errors.New("the rollout changed before the release"))
		}
	}
	allowed, err := irprojector.ManagesRevisionServices(ctx, p.reconciler.Client, p.isvc, c, ir)
	if err != nil {
		return err
	}
	if !allowed {
		delete(p.referenced, c)
	}
	return nil
}

func (p *servicePass) coordinationModes() map[v1beta1.ComponentType]constants.DeploymentModeType {
	if !irprojector.ReferencesReplicas(p.isvc) {
		return p.resolved.Modes
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{}
	for c, mode := range p.resolved.Modes {
		if p.referenced[c] != nil {
			modes[c] = mode
		}
	}
	return modes
}

// releaseReferencedReplicas gives each held replica back with its current pairing protocol.
// A refused release is reported so a missing controller identity cannot block service deletion.
func (p *servicePass) releaseReferencedReplicas(ctx context.Context) error {
	for _, c := range irprojector.ReferencedRoles(p.isvc) {
		ir := &v1beta1.InferenceReplica{}
		if err := p.reconciler.Get(ctx, irprojector.RoleReplicaKey(p.isvc, c), ir); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return errors.Wrapf(err, "release InferenceReplica %s", irprojector.RoleReplicaName(p.isvc, c))
		}
		err := irprojector.ReleaseRolloutControl(ctx, p.reconciler.Client, p.reconciler.APIReader, p.isvc, ir)
		if errors.Is(err, irprojector.ErrReleaseForbidden) {
			p.reconciler.Recorder.Event(p.isvc, v1.EventTypeWarning, ReasonReplicaRefReleaseDenied, err.Error())
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// frontReferencedReplica reports whether the named replica can serve the role and returns its serving ports.
// A missing or invalid replica leaves the role unready. An unreadable revision leaves the stable Service's ports in place.
func (r *InferenceServiceReconciler) frontReferencedReplica(
	ctx context.Context, isvc *v1beta1.InferenceService, isvcConfig *controllerconfig.InferenceServicesConfig,
	deployConfig *controllerconfig.DeployConfig, c v1beta1.ComponentType,
) (*v1beta1.InferenceReplica, []v1.ContainerPort, error) {
	field := validation.ReplicaRefsField(c)
	name := irprojector.RoleReplicaName(isvc, c)
	ir := &v1beta1.InferenceReplica{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: isvc.Namespace, Name: name}, ir); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, nil, errors.Wrapf(err, "get InferenceReplica %s/%s", isvc.Namespace, name)
		}
		r.markReplicaRefUnavailable(isvc, c, ReasonReplicaRefMissing, fmt.Sprintf("InferenceReplica %s named by %s does not exist", name, field))
		return nil, nil, nil
	}
	if parent := validation.ProjectedBy(ir); parent != "" {
		r.markReplicaRefUnavailable(isvc, c, ReasonReplicaRefInvalid, fmt.Sprintf("InferenceReplica %s named by %s is projected by InferenceService %s", name, field, parent))
		return nil, nil, nil
	}
	if ir.Spec.Component != c {
		r.markReplicaRefUnavailable(isvc, c, ReasonReplicaRefInvalid, fmt.Sprintf("InferenceReplica %s named by %s has component %s", name, field, ir.Spec.Component))
		return nil, nil, nil
	}
	podSpec, leaderOnly, err := replicaServingTemplate(ctx, r.Client, ir)
	if err != nil {
		return nil, nil, err
	}
	if podSpec != nil {
		b := &components.BaseComponentFields{
			Piece:        render.Piece{InferenceServiceConfig: isvcConfig},
			Client:       r.Client,
			Scheme:       r.Scheme,
			DeployConfig: deployConfig,
		}
		meta := metav1.ObjectMeta{
			Name:      render.ComponentName(isvc, c),
			Namespace: isvc.Namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(c),
			},
		}
		if err := components.ReconcileStableSubresources(ctx, b, isvc, c, ir.NamePrefix(), leaderOnly, nil, meta, podSpec); err != nil {
			return nil, nil, errors.Wrapf(err, "front InferenceReplica %s for %s", name, c)
		}
	}
	cs := isvc.Status.Components[c]
	cs.ScaleTargetRef = &v1beta1.ScaleTargetRef{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceReplica", Name: ir.Name}
	isvc.Status.Components[c] = cs
	return ir, servingPorts(podSpec), nil
}

// servingPorts returns the container ports of a serving template in
// container order, the set the per-revision routing Service publishes from;
// nil for no template.
func servingPorts(podSpec *v1.PodSpec) []v1.ContainerPort {
	if podSpec == nil {
		return nil
	}
	var ports []v1.ContainerPort
	for _, ctr := range podSpec.Containers {
		ports = append(ports, ctr.Ports...)
	}
	return ports
}

// markReplicaRefUnavailable sets a role's ready condition False with the
// reason, drops the role's scale target so the route builders stop treating
// it as serving, and records a Warning event. The service cannot create what
// it does not own, so this is a report, not an error.
func (r *InferenceServiceReconciler) markReplicaRefUnavailable(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, reason, message string) {
	readyType := roleReadyCondition(c)
	isvc.Status.SetCondition(readyType, &knapis.Condition{Type: readyType, Status: v1.ConditionFalse, Reason: reason, Message: message})
	cs := isvc.Status.Components[c]
	cs.ScaleTargetRef = nil
	isvc.Status.Components[c] = cs
	r.Recorder.Event(isvc, v1.EventTypeWarning, reason, message)
}

// roleReadyCondition is the top-level condition that reports a role's
// readiness; a value that names no role reads as the engine's.
func roleReadyCondition(c v1beta1.ComponentType) knapis.ConditionType {
	if cond, ok := v1beta1.ReadyConditionOf(c); ok {
		return cond
	}
	return v1beta1.EngineReady
}

// replicaServingTemplate returns the pod template a role's stable Service
// publishes ports from and whether each Instance has a leader the Service
// selects: the stored runners when the replica carries them (the leader's
// template when there is one, else the single runner's), else the payload of
// the replica's current ControllerRevision (a replica rendered from refs
// stores no runners), else, while the replica names no revision, an empty
// template, which the Service reconciler maps to the default port. A nil
// template without an error means the named revision is not found: the
// caller leaves the Service as it is rather than rewrite its ports.
func replicaServingTemplate(ctx context.Context, c client.Client, ir *v1beta1.InferenceReplica) (*v1.PodSpec, bool, error) {
	var primary *v1.PodSpec
	leader := false
	for i := range ir.Spec.Runners {
		switch runner := &ir.Spec.Runners[i]; runner.Name {
		case v1beta1.RunnerNameLeader:
			primary, leader = &runner.Template.Spec, true
		case v1beta1.RunnerNameDefault:
			primary = &runner.Template.Spec
		}
	}
	if primary != nil {
		return primary.DeepCopy(), leader, nil
	}
	name := ir.Status.CurrentRevision
	if name == "" {
		name = ir.Status.UpdateRevision
	}
	if name != "" {
		cr := &appsv1.ControllerRevision{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ir.Namespace, Name: name}, cr); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, errors.Wrapf(err, "get ControllerRevision %s/%s", ir.Namespace, name)
		}
		if payload, err := revision.PayloadFromControllerRevision(cr); err == nil && payload != nil && payload.PodSpec != nil {
			return payload.PodSpec, payload.WorkerPodSpec != nil, nil
		}
	}
	return &v1.PodSpec{Containers: []v1.Container{{}}}, false, nil
}
