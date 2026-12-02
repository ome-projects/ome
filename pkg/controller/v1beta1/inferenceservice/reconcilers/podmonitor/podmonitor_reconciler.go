package podmonitor

import (
	"context"
	"slices"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

var log = logf.Log.WithName("PodMonitorReconciler")

type PodMonitorReconciler struct {
	client     client.Client
	scheme     *runtime.Scheme
	PodMonitor *monitoringv1.PodMonitor
}

func NewPodMonitorReconciler(client client.Client,
	scheme *runtime.Scheme,
	componentMeta metav1.ObjectMeta,
	podSpec *corev1.PodSpec,
	scrape controllerconfig.PodMonitorConfig,
) *PodMonitorReconciler {
	return &PodMonitorReconciler{
		client:     client,
		scheme:     scheme,
		PodMonitor: createPodMonitor(componentMeta, podSpec, scrape),
	}
}

func createPodMonitor(componentMeta metav1.ObjectMeta, podSpec *corev1.PodSpec, scrape controllerconfig.PodMonitorConfig) *monitoringv1.PodMonitor {
	appLabel := constants.TruncateNameWithMaxLength(componentMeta.Name, 63)

	return &monitoringv1.PodMonitor{
		ObjectMeta: metav1.ObjectMeta{
			Name:      componentMeta.Name,
			Namespace: componentMeta.Namespace,
			Labels: map[string]string{
				"app": appLabel,
			},
		},
		Spec: monitoringv1.PodMonitorSpec{
			NamespaceSelector: monitoringv1.NamespaceSelector{
				MatchNames: []string{componentMeta.Namespace},
			},
			Selector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": appLabel,
				},
			},
			PodMetricsEndpoints: ScrapeEndpoints(scrape, podSpec, componentMeta.Annotations),
		},
	}
}

func (r *PodMonitorReconciler) checkPodMonitorExist() (constants.CheckResultType, *monitoringv1.PodMonitor, error) {
	existing := &monitoringv1.PodMonitor{}
	err := r.client.Get(context.TODO(), types.NamespacedName{
		Namespace: r.PodMonitor.Namespace,
		Name:      r.PodMonitor.Name,
	}, existing)
	if err != nil {
		if apierr.IsNotFound(err) {
			return constants.CheckResultCreate, nil, nil
		}
		log.Info("Failed to get existing PodMonitor", "Namespace", r.PodMonitor.Namespace, "Name", r.PodMonitor.Name)
		return constants.CheckResultUnknown, nil, err
	}

	if semanticPodMonitorEquals(r.PodMonitor, existing) {
		return constants.CheckResultExisted, existing, nil
	}
	return constants.CheckResultUpdate, existing, nil
}

// semanticPodMonitorEquals reports whether the live PodMonitor already matches
// the desired one for every field OME manages. The Prometheus operator defaults
// a number of PodMetricsEndpoint fields (scheme, interval, scrapeTimeout, path,
// honorLabels, etc.) onto the stored object whenever the desired endpoint omits
// them, so the live endpoints are always richer than the minimal ones OME
// builds. Comparing the full endpoint structs would therefore diff on every
// reconcile and trigger a perpetual no-op Update. We compare only OME's managed
// sub-fields rather than re-introducing the operator defaults in code.
func semanticPodMonitorEquals(desired, existing *monitoringv1.PodMonitor) bool {
	return equality.Semantic.DeepEqual(desired.Spec.Selector, existing.Spec.Selector) &&
		equality.Semantic.DeepEqual(desired.Spec.NamespaceSelector, existing.Spec.NamespaceSelector) &&
		equality.Semantic.DeepEqual(managedEndpoints(desired.Spec.PodMetricsEndpoints), managedEndpoints(existing.Spec.PodMetricsEndpoints))
}

// managedEndpoints projects each PodMetricsEndpoint down to only the fields OME
// sets in createPodMonitor (port/portName, path, interval), discarding every
// operator-defaulted field so the equality check ignores them.
func managedEndpoints(endpoints []monitoringv1.PodMetricsEndpoint) []monitoringv1.PodMetricsEndpoint {
	if endpoints == nil {
		return nil
	}
	managed := make([]monitoringv1.PodMetricsEndpoint, len(endpoints))
	for i, ep := range endpoints {
		managed[i] = monitoringv1.PodMetricsEndpoint{
			Port:     ep.Port,
			Path:     ep.Path,
			Interval: ep.Interval,
		}
	}
	return managed
}

// An interval edit keeps the collector's settings on each endpoint that still has the same port and path.
func updatedEndpoints(existing, desired []monitoringv1.PodMetricsEndpoint) []monitoringv1.PodMetricsEndpoint {
	type address struct{ port, path string }
	previous := make(map[address][]monitoringv1.PodMetricsEndpoint, len(existing))
	for _, ep := range existing {
		key := address{ptr.Deref(ep.Port, ""), ep.Path}
		previous[key] = append(previous[key], ep)
	}
	updated := slices.Clone(desired)
	for i, ep := range updated {
		key := address{ptr.Deref(ep.Port, ""), ep.Path}
		if matches := previous[key]; len(matches) > 0 {
			updated[i] = matches[0]
			updated[i].Interval = ep.Interval
			previous[key] = matches[1:]
		}
	}
	return updated
}

// A scrape edit changes the selectors and endpoints on the live object so other controllers keep their settings.
func updatePodMonitor(existing, desired *monitoringv1.PodMonitor) error {
	owner := metav1.GetControllerOfNoCopy(desired)
	if current := metav1.GetControllerOfNoCopy(existing); owner != nil && current != nil && current.UID != owner.UID {
		return &controllerutil.AlreadyOwnedError{Object: existing, Owner: *current}
	}
	existing.Spec.Selector = desired.Spec.Selector
	existing.Spec.NamespaceSelector = desired.Spec.NamespaceSelector
	existing.Spec.PodMetricsEndpoints = updatedEndpoints(existing.Spec.PodMetricsEndpoints, desired.Spec.PodMetricsEndpoints)
	existing.Labels = labels.Merge(existing.Labels, desired.Labels)
	if owner != nil {
		existing.OwnerReferences = slices.DeleteFunc(existing.OwnerReferences, func(ref metav1.OwnerReference) bool {
			return ptr.Deref(ref.Controller, false) || ref.UID == owner.UID
		})
		existing.OwnerReferences = append(existing.OwnerReferences, *owner)
	}
	return nil
}

func (r *PodMonitorReconciler) Reconcile() (*monitoringv1.PodMonitor, error) {
	checkResult, existing, err := r.checkPodMonitorExist()
	log.V(1).Info("PodMonitor reconcile", "checkResult", checkResult, "err", err)
	if err != nil {
		return nil, err
	}

	switch checkResult {
	case constants.CheckResultCreate:
		err = r.client.Create(context.TODO(), r.PodMonitor)
		if err != nil {
			log.Error(err, "Failed to create PodMonitor", "Namespace", r.PodMonitor.Namespace, "Name", r.PodMonitor.Name)
			return nil, err
		}
		return r.PodMonitor, nil
	case constants.CheckResultUpdate:
		if err := updatePodMonitor(existing, r.PodMonitor); err != nil {
			return nil, err
		}
		err = r.client.Update(context.TODO(), existing)
		if err != nil {
			log.Info("Failed to update PodMonitor", "Namespace", r.PodMonitor.Namespace, "Name", r.PodMonitor.Name)
			return nil, err
		}
		return existing, nil
	default:
		return existing, nil
	}
}
