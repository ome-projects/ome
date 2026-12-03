package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

type routingServiceObservation struct {
	side     v1beta1.ComponentType
	protocol string
	present  bool
}

// ReadRouting copies both lists while the pods and traffic table belong to this tick.
func (v *TickView) ReadRouting(ctx context.Context, reads client.Reader) error {
	return v.ReadRoutingFor(ctx, reads, client.ObjectKeyFromObject(v.Service))
}

// ReadRoutingFor also reads any Services and endpoints left after the workload is deleted.
func (v *TickView) ReadRoutingFor(ctx context.Context, reads client.Reader, key client.ObjectKey) error {
	scope := []client.ListOption{client.InNamespace(key.Namespace),
		client.MatchingLabels{constants.InferenceServicePodLabelKey: key.Name}}
	var services corev1.ServiceList
	if err := reads.List(ctx, &services, scope...); err != nil {
		return fmt.Errorf("read traffic sample Services: %w", err)
	}
	var endpoints discoveryv1.EndpointSliceList
	if err := reads.List(ctx, &endpoints, scope...); err != nil {
		return fmt.Errorf("read traffic sample EndpointSlices: %w", err)
	}
	v.Services, v.EndpointSlices = services.Items, endpoints.Items
	return nil
}

// A router reads each traffic target's protocol from the Service named by that target.
// Old and new revisions can publish different protocols in the same pass.
func (d *driver) checkRoutingServiceProtocols(ctx context.Context, isvc *v1beta1.InferenceService) error {
	var services corev1.ServiceList
	if err := d.cluster.cli.List(ctx, &services, client.InNamespace(isvc.Namespace)); err != nil {
		return fmt.Errorf("list routing Services: %w", err)
	}
	byName := make(map[string]*corev1.Service, len(services.Items))
	for i := range services.Items {
		svc := &services.Items[i]
		owned := metav1.IsControlledBy(svc, isvc)
		labeled := svc.Labels[constants.InferenceServicePodLabelKey] == isvc.Name
		if _, selected := svc.Spec.Selector[query.LabelPairingProtocol]; selected && (owned || labeled) {
			return fmt.Errorf("Service %s selects pods by pairing protocol", svc.Name)
		}
		if !owned {
			// An occupied name cannot stand in for a deleted routing Service.
			byName[svc.Name] = nil
			continue
		}
		byName[svc.Name] = svc
	}
	if err := d.observeRoutingServicePresence(ctx, isvc, byName); err != nil {
		return err
	}
	for _, side := range slices.Sorted(maps.Keys(isvc.Status.Components)) {
		for _, target := range isvc.Status.Components[side].Traffic {
			svc, exists := byName[target.RevisionName]
			if exists && svc == nil {
				return fmt.Errorf("%s traffic target names Service %s outside its workload", side, target.RevisionName)
			}
			if err := d.checkRoutingTarget(ctx, isvc, side, target, svc); err != nil {
				return err
			}
		}
	}
	return nil
}

// A Service that disappears while the replica still needs it cannot justify
// a later traffic target, even when this pass sends its traffic elsewhere.
func (d *driver) observeRoutingServicePresence(ctx context.Context, isvc *v1beta1.InferenceService, services map[string]*corev1.Service) error {
	for name, seen := range d.publishedRoutingProtocols {
		present := services[name] != nil
		if present == seen.present {
			continue
		}
		if !present {
			protected, err := d.replicaNeedsRoutingService(ctx, isvc, seen.side, revisionHashOfService(name))
			if err != nil {
				return err
			}
			if protected {
				delete(d.publishedRoutingProtocols, name)
				continue
			}
		}
		seen.present = present
		d.publishedRoutingProtocols[name] = seen
	}
	return nil
}

func (d *driver) checkRoutingTarget(ctx context.Context, isvc *v1beta1.InferenceService, side v1beta1.ComponentType, target v1beta1.ComponentTrafficTarget, svc *corev1.Service) error {
	if svc == nil {
		return d.checkMissingRoutingService(ctx, isvc, side, target)
	}
	if svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return fmt.Errorf("%s traffic target names headless Service %s", side, svc.Name)
	}
	hash := svc.Labels[query.LabelRevisionHash]
	prefix := irprojector.RoleReplicaPrefix(isvc, side)
	if hash == "" || svc.Name != coordination.PerRevisionServiceName(prefix, side, hash) {
		return fmt.Errorf("%s traffic target names Service %s outside its component revision", side, svc.Name)
	}
	protocol, labeled := svc.Labels[query.LabelPairingProtocol]
	if protocol != target.PairingProtocol || labeled != (target.PairingProtocol != "") {
		return fmt.Errorf("%s routing Service %s has protocol %q (label present=%t), traffic target publishes %q",
			side, svc.Name, protocol, labeled, target.PairingProtocol)
	}
	if d.publishedRoutingProtocols == nil {
		d.publishedRoutingProtocols = make(map[string]routingServiceObservation)
	}
	d.publishedRoutingProtocols[svc.Name] = routingServiceObservation{side: side, protocol: protocol, present: true}
	return nil
}

// Status can still name a collected Service. A rollback keeps an existing
// Service, but OME creates a collected one again when a pod needs it.
func (d *driver) checkMissingRoutingService(ctx context.Context, isvc *v1beta1.InferenceService, side v1beta1.ComponentType, published v1beta1.ComponentTrafficTarget) error {
	name := published.RevisionName
	missing := fmt.Errorf("%s traffic target names missing routing Service %s", side, name)
	seen, known := d.publishedRoutingProtocols[name]
	if !known || seen.protocol != published.PairingProtocol {
		return missing
	}
	hash := revisionHashOfService(name)
	prefix := irprojector.RoleReplicaPrefix(isvc, side)
	if name != coordination.PerRevisionServiceName(prefix, side, hash) {
		return missing
	}
	hasPods, err := d.routingRevisionHasPods(ctx, isvc, side, hash)
	if err != nil {
		return err
	}
	if hasPods {
		return missing
	}
	return nil
}

func (d *driver) replicaNeedsRoutingService(ctx context.Context, isvc *v1beta1.InferenceService, side v1beta1.ComponentType, hash string) (bool, error) {
	ir, err := irprojector.ComponentIRFor(ctx, d.cluster.cli, isvc, side)
	if err != nil {
		return false, err
	}
	target, err := coordination.ReplicaRollTargetHash(ctx, d.cluster.cli, ir)
	if err != nil || target == hash {
		return target == hash, err
	}
	return d.routingRevisionHasPods(ctx, isvc, side, hash)
}

func (d *driver) routingRevisionHasPods(ctx context.Context, isvc *v1beta1.InferenceService, side v1beta1.ComponentType, hash string) (bool, error) {
	labels := d.selectorLabels(side)
	labels[constants.InferenceServicePodLabelKey] = irprojector.RoleReplicaPrefix(isvc, side)
	labels[query.LabelRevisionHash] = hash
	var pods corev1.PodList
	if err := d.cluster.cli.List(ctx, &pods, client.InNamespace(isvc.Namespace), client.MatchingLabels(labels)); err != nil {
		return false, fmt.Errorf("list %s pods of revision %s: %w", side, hash, err)
	}
	return len(pods.Items) != 0, nil
}
