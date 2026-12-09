package rolloutspec

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

// The rule this file checks: every pod that is live, Ready and serving
// is listed in the Service of its version, and no Service entry points at a
// pod that is gone. On a cluster the endpoints controller writes that list
// from three things OME owns: the Service's selector, the pod's labels, and
// the pod's readiness with OME's serving gate. No replay lane runs that
// controller. This file derives the list instead. It asks the production
// code which Services the service controller keeps for the pods of one
// tick, and it applies the endpoints controller's own rule to each pod.
//
// A list worked out this way cannot hold a pod that is gone. So the half of
// the rule about an entry that outlives its pod has no test here, and
// only a cluster shows it.

// ServiceList is the routed Service OME keeps for one version of a
// Component, with the list a correct endpoints controller would publish
// for it from the pods of one tick.
type ServiceList struct {
	// Name is the Service's name, Version the revision hash it is built
	// for and Selector its selector, as the production builder writes them.
	Name, Version string
	Selector      map[string]string
	// Entries names every pod the selector matches that has not ended: the
	// endpoints controller keeps an entry for each. Listed names the
	// entries it publishes as ready. Both keep the order of the pods.
	Entries, Listed []string
	// OwnCount is how many pods of the version the service controller
	// itself counts as serving.
	OwnCount int32
}

// DerivedLists are the routed Services of one Component on one tick.
type DerivedLists struct {
	Lists    []ServiceList
	listedIn map[string]string
}

// ListedIn names the Service that lists the pod as ready, empty for none.
func (d *DerivedLists) ListedIn(pod string) string { return d.listedIn[pod] }

// ServiceOf names the Service of the pod's own version, empty when the
// service controller keeps none for it.
func (d *DerivedLists) ServiceOf(pod *corev1.Pod) string {
	if list := d.of(pod.Labels[query.LabelRevisionHash]); list != nil {
		return list.Name
	}
	return ""
}

// of returns the Service built for a version, nil when there is none.
func (d *DerivedLists) of(version string) *ServiceList {
	for i := range d.Lists {
		if d.Lists[i].Version == version {
			return &d.Lists[i]
		}
	}
	return nil
}

// listing counts the Services that list some pod.
func (d *DerivedLists) listing() int {
	n := 0
	for i := range d.Lists {
		if len(d.Lists[i].Listed) > 0 {
			n++
		}
	}
	return n
}

// String renders the lists for a tick-by-tick trace: each Service with the
// pods it lists and the service controller's own count.
func (d *DerivedLists) String() string {
	if len(d.Lists) == 0 {
		return "no Service"
	}
	parts := make([]string, 0, len(d.Lists))
	for _, list := range d.Lists {
		parts = append(parts, fmt.Sprintf("%s lists [%s], own count %d", list.Name, strings.Join(list.Listed, " "), list.OwnCount))
	}
	return strings.Join(parts, "; ")
}

// routedPort stands for the port a runner listens on. The production
// builder refuses to build a Service without one, and the port does not
// enter the selector.
var routedPort = []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}

// DeriveServiceLists derives the routed Services of one Component from the
// pods of one tick. The versions, each version's routing shape and each
// version's own serving count come from the service controller's reading
// of the pods (coordination.ObservePerRevisionPods). Each selector comes
// from the production builder (coordination.BuildPerRevisionRoutingService).
// Which selected pods are listed is the endpoints controller's rule.
func DeriveServiceLists(ctx context.Context, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, pods []*corev1.Pod) (*DerivedLists, error) {
	total, own, routing, _, err := coordination.ObservePerRevisionPods(ctx, podLister{pods: pods}, isvc, []v1beta1.ComponentType{component}, false)
	if err != nil {
		return nil, fmt.Errorf("read the pods of %s as the service controller reads them: %w", component, err)
	}
	out := &DerivedLists{listedIn: map[string]string{}}
	for _, version := range coordination.SortedRevisionHashes(total[component]) {
		if version == "" {
			continue
		}
		svc, err := coordination.BuildPerRevisionRoutingService(isvc, component, version, routing[component][version], routedPort, nil)
		if err != nil {
			return nil, fmt.Errorf("build the Service of %s version %s: %w", component, version, err)
		}
		list := ServiceList{Name: svc.Name, Version: version, Selector: svc.Spec.Selector, OwnCount: own[component][version]}
		selects := labels.SelectorFromSet(svc.Spec.Selector)
		for _, pod := range pods {
			if !selects.Matches(labels.Set(pod.Labels)) || PodEnded(pod) {
				continue
			}
			list.Entries = append(list.Entries, pod.Name)
			if key, _ := notPublished(pod); key != "" {
				continue
			}
			list.Listed = append(list.Listed, pod.Name)
			if out.listedIn[pod.Name] == "" {
				out.listedIn[pod.Name] = svc.Name
			}
		}
		out.Lists = append(out.Lists, list)
	}
	return out, nil
}

// PodEnded reports a terminal phase. EndpointSlices exclude the pod even when its last Ready condition is True.
func PodEnded(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// podConditionTrue reports whether the pod carries the condition as True.
func podConditionTrue(pod *corev1.Pod, kind corev1.PodConditionType) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == kind {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// notPublished says why a selected pod is not published as a ready
// endpoint, as a short key and in words. Both are empty for a pod that is
// published. The rule is Kubernetes's: the kubelet reports a pod Ready only
// while every readiness gate the pod declares is True, and the endpoints
// controller publishes a pod as ready while it is Ready and nobody has
// asked for its deletion. A lane has no kubelet, so the gates are read
// beside the Ready condition the walk wrote.
func notPublished(pod *corev1.Pod) (key, words string) {
	if pod.DeletionTimestamp != nil {
		return "being-deleted", "it is being deleted"
	}
	if PodEnded(pod) {
		return "ended", fmt.Sprintf("its phase is %s", pod.Status.Phase)
	}
	for _, gate := range pod.Spec.ReadinessGates {
		if !podConditionTrue(pod, gate.ConditionType) {
			return "gate-closed", fmt.Sprintf("its readiness gate %s is not True", gate.ConditionType)
		}
	}
	if !podConditionTrue(pod, corev1.PodReady) {
		return "not-ready", "its Ready condition is not True"
	}
	return "", ""
}

// WhyNotListed says why the Service of the pod's own version does not list
// the pod, as a short key and in words. Both are empty when it does.
func (d *DerivedLists) WhyNotListed(pod *corev1.Pod) (key, words string) {
	version := pod.Labels[query.LabelRevisionHash]
	if version == "" {
		return "no-version-label", "it carries no version label"
	}
	list := d.of(version)
	if list == nil {
		return "no-service", fmt.Sprintf("the service controller keeps no Service for version %s", version)
	}
	for _, label := range sortedKeys(list.Selector) {
		if pod.Labels[label] != list.Selector[label] {
			return "label[" + label + "]", fmt.Sprintf("its label %s reads %q and Service %s selects %q", label, pod.Labels[label], list.Name, list.Selector[label])
		}
	}
	return notPublished(pod)
}

// ListedButForDeletion reports a pod that is being deleted and that the
// Service of its version would list otherwise: its labels match, it is
// Ready and every readiness gate it declares is True.
func (d *DerivedLists) ListedButForDeletion(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp == nil {
		return false
	}
	kept := pod.DeepCopy()
	kept.DeletionTimestamp = nil
	key, _ := d.WhyNotListed(kept)
	return key == ""
}

// CountedServing reports whether OME itself counts the pod as serving
// traffic: the engine's own count of serving pods, asked about this pod
// alone.
func CountedServing(pod *corev1.Pod) bool {
	return status.CountServingPods([]*corev1.Pod{pod}) == 1
}

// The classes of a ListFinding.
const (
	// ListServingNotListed: OME counts a pod as serving, and the Service of
	// the pod's version does not list it. A user would see a healthy pod
	// that gets no traffic.
	ListServingNotListed = "serving-pod-not-listed"
	// ListListedNotCounted: a Service lists a pod that OME does not count
	// as serving.
	ListListedNotCounted = "listed-pod-not-counted"
	// ListOtherVersion: the Service of one version keeps an entry for a pod
	// of another version. A user would see traffic meant for one version
	// answered by another.
	ListOtherVersion = "other-version-listed"
	// ListOwnCountDiffers: the service controller's own count of a
	// version's serving pods is not the length of the version's list.
	ListOwnCountDiffers = "own-count-differs"
)

// ListFinding is one place where OME's own count of serving pods and a
// derived list disagree on one tick.
type ListFinding struct {
	// Class is the stable key a record groups by: the kind and, in
	// brackets, the reason, with no name or number in it.
	Class string
	// Pod is the pod the finding is about, empty for a finding about a
	// whole Service.
	Pod string
	// Detail is the one-line account with the names and numbers.
	Detail string
}

// Findings compares OME's own count with the derived lists over the pods
// the lists were derived from.
func (d *DerivedLists) Findings(pods []*corev1.Pod) []ListFinding {
	var out []ListFinding
	version := make(map[string]string, len(pods))
	for _, pod := range pods {
		version[pod.Name] = pod.Labels[query.LabelRevisionHash]
		own := d.of(version[pod.Name])
		listed := own != nil && slices.Contains(own.Listed, pod.Name)
		switch counted := CountedServing(pod); {
		case counted && !listed:
			key, words := d.WhyNotListed(pod)
			out = append(out, ListFinding{
				Class: ListServingNotListed + "[" + key + "]", Pod: pod.Name,
				Detail: fmt.Sprintf("OME counts pod %s as serving, and the Service of its version does not list it: %s", pod.Name, words),
			})
		case listed && !counted:
			out = append(out, ListFinding{
				Class: ListListedNotCounted, Pod: pod.Name,
				Detail: fmt.Sprintf("Service %s lists pod %s, and OME does not count the pod as serving", own.Name, pod.Name),
			})
		}
	}
	for _, list := range d.Lists {
		for _, name := range list.Entries {
			if version[name] != list.Version {
				out = append(out, ListFinding{
					Class: ListOtherVersion, Pod: name,
					Detail: fmt.Sprintf("Service %s of version %s keeps an entry for pod %s of version %q", list.Name, list.Version, name, version[name]),
				})
			}
		}
		if finding, differs := d.ownCountFinding(list, pods); differs {
			out = append(out, finding)
		}
	}
	return out
}

// ownCountFinding compares the service controller's own count of the
// version's serving pods with the list. A Service lists one pod per
// Instance. The own count also counts the workers of a gang whose leader
// serves, so for a version with workers the two are compared as nothing
// against something. The finding names the pods of the version that report
// Ready and that the Service does not list, each with the reason.
func (d *DerivedLists) ownCountFinding(l ServiceList, pods []*corev1.Pod) (ListFinding, bool) {
	workers := slices.ContainsFunc(pods, func(pod *corev1.Pod) bool {
		return pod.Labels[query.LabelRevisionHash] == l.Version && !query.RoutedRunner(pod)
	})
	listed := int32(len(l.Listed))
	same := l.OwnCount == listed
	if workers {
		same = (l.OwnCount == 0) == (listed == 0)
	}
	if same {
		return ListFinding{}, false
	}
	detail := fmt.Sprintf("the service controller counts %d serving pod(s) of version %s, and Service %s lists %d", l.OwnCount, l.Version, l.Name, listed)
	var unlisted []string
	for _, pod := range pods {
		if pod.Labels[query.LabelRevisionHash] != l.Version || !query.RoutedRunner(pod) || !podConditionTrue(pod, corev1.PodReady) || slices.Contains(l.Listed, pod.Name) {
			continue
		}
		_, words := d.WhyNotListed(pod)
		unlisted = append(unlisted, fmt.Sprintf("pod %s reports Ready and %s", pod.Name, words))
	}
	if len(unlisted) > 2 {
		unlisted = append(unlisted[:2], fmt.Sprintf("%d more pod(s) the same way", len(unlisted)-2))
	}
	if len(unlisted) > 0 {
		detail += ": " + strings.Join(unlisted, ", ")
	}
	return ListFinding{Class: ListOwnCountDiffers, Detail: detail}, true
}

// podLister answers the production pod listing from the pods of one tick.
// It hands out copies, so a reader cannot change a tick's pods.
type podLister struct {
	pods []*corev1.Pod
}

var _ client.Reader = podLister{}

func (r podLister) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	into, ok := obj.(*corev1.Pod)
	if !ok {
		return fmt.Errorf("the pods of a tick answer a read of a pod, not of %T", obj)
	}
	for _, pod := range r.pods {
		if pod.Namespace == key.Namespace && pod.Name == key.Name {
			pod.DeepCopyInto(into)
			return nil
		}
	}
	return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, key.Name)
}

func (r podLister) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	into, ok := list.(*corev1.PodList)
	if !ok {
		return fmt.Errorf("the pods of a tick answer a list of pods, not of %T", list)
	}
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	if options.FieldSelector != nil && !options.FieldSelector.Empty() {
		return fmt.Errorf("the pods of a tick carry no field index: list them by label, not by %s", options.FieldSelector)
	}
	for _, pod := range r.pods {
		if options.Namespace != "" && pod.Namespace != options.Namespace {
			continue
		}
		if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		into.Items = append(into.Items, *pod.DeepCopy())
	}
	return nil
}
