package replay

import (
	"context"
	"encoding/json"
	"fmt"

	"gomodules.xyz/jsonpatch/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const podRefusalStatus = "pod.refusalStatus"

type refusalVariant struct {
	takesResource     bool
	onlyRefusalStatus bool
}

var refusalVariants = map[string]refusalVariant{
	"OutOfResource":                      {takesResource: true},
	"NodeAffinity":                       {onlyRefusalStatus: true},
	evictedReason:                        {onlyRefusalStatus: true},
	query.ReasonUnexpectedAdmissionError: {},
}

// refusalReason reads the pod status reason an event reports. The eviction
// event always reports an eviction, whatever variant or resource it carries.
func refusalReason(event TimelineEvent) (string, error) {
	if event.ID == "pod.evicted" {
		return evictedReason, nil
	}
	variant, known := refusalVariants[event.Variant]
	if !known {
		return "", fmt.Errorf("replay: %s has no refusal reason %q", event.ID, event.Variant)
	}
	if variant.takesResource {
		return outOfResourceReason(event)
	}
	if failure := checkRefusalEventAndResource(event, variant); failure != nil {
		return "", failure
	}
	return event.Variant, nil
}

func outOfResourceReason(event TimelineEvent) (string, error) {
	if event.Args.Resource == "" {
		return "", fmt.Errorf("replay: %s needs the resource the node ran out of", event.Key())
	}
	return outOfResourceReasonPrefix + event.Args.Resource, nil
}

func checkRefusalEventAndResource(event TimelineEvent, variant refusalVariant) error {
	if variant.onlyRefusalStatus && event.ID != podRefusalStatus {
		return fmt.Errorf("replay: %s requires %s to report this reason", event.Key(), podRefusalStatus)
	}
	if event.Args.Resource != "" {
		return fmt.Errorf("replay: %s names no resource", event.Key())
	}
	return nil
}

func applyRefusalStatus(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	return patchPodRefusal(ctx, d, ev, nil)
}

// The refusal event patches three status fields while the kubelet owns readiness and container reports.
// A complete kubelet report clears readiness and records the container outcome.
func patchPodRefusal(callContext context.Context, replay *driver, event TimelineEvent, reportContainers func(*corev1.Pod)) (string, error) {
	pod, reason, failure := refusalTarget(callContext, replay, event)
	if failure != nil {
		return "", failure
	}
	patch, detail, failure := refusalPatch(replay, event, pod, reason, reportContainers)
	if failure != nil {
		return "", failure
	}
	failure = replay.staging(func() error { return replay.cli.Status().Patch(callContext, pod, patch) })
	return detail, failure
}

func refusalTarget(callContext context.Context, replay *driver, event TimelineEvent) (*corev1.Pod, string, error) {
	reference, failure := requirePod(event)
	if failure != nil {
		return nil, "", failure
	}
	reason, failure := refusalReason(event)
	if failure != nil {
		return nil, "", failure
	}
	pod, failure := replay.getPod(callContext, replay.podName(reference))
	if failure != nil {
		return nil, "", failure
	}
	if failure := checkPodBindingAndIdentity(event, pod); failure != nil {
		return nil, "", failure
	}
	return pod, reason, nil
}

func checkPodBindingAndIdentity(event TimelineEvent, pod *corev1.Pod) error {
	if pod.Spec.NodeName == "" {
		return fmt.Errorf("replay: %s: pod %s is not bound to a node", event.ID, pod.Name)
	}
	if event.Args.UID != "" && string(pod.UID) != event.Args.UID {
		return fmt.Errorf("replay: %s: pod %s has UID %q, expected %q", event.ID, pod.Name, pod.UID, event.Args.UID)
	}
	return nil
}

func refusalPatch(replay *driver, event TimelineEvent, pod *corev1.Pod, reason string,
	reportContainers func(*corev1.Pod)) (client.Patch, string, error) {
	if reportContainers != nil {
		patch, detail := completeReportPatch(replay, event, pod, reason, reportContainers)
		return patch, detail, nil
	}
	return statusOnlyRefusalPatch(replay, event, pod, reason)
}

func completeReportPatch(replay *driver, event TimelineEvent, pod *corev1.Pod, reason string,
	reportContainers func(*corev1.Pod)) (client.Patch, string) {
	// The version from the read protects a newer container report on the same pod.
	patch := client.MergeFromWithOptions(pod.DeepCopy(), client.MergeFromWithOptimisticLock{})
	detail := setPodRefusal(pod, reason, event.Args.Message)
	clearPodReadiness(replay, pod)
	reportContainers(pod)
	return patch, detail
}

func statusOnlyRefusalPatch(replay *driver, event TimelineEvent, pod *corev1.Pod, reason string) (client.Patch, string, error) {
	detail := setPodRefusal(pod, reason, event.Args.Message)
	patch, failure := boundRefusalPatch(pod)
	if failure != nil {
		return nil, "", failure
	}
	detail += fmt.Sprintf(" uid=%s message=%q", replay.norm.uid(string(pod.UID)), event.Args.Message)
	return patch, detail, nil
}

func setPodRefusal(pod *corev1.Pod, reason, message string) string {
	pod.Status.Phase, pod.Status.Reason, pod.Status.Message = corev1.PodFailed, reason, message
	return "pod=" + pod.Name + " reason=" + reason
}

func clearPodReadiness(replay *driver, pod *corev1.Pod) {
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, replay.clock.Now())
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, replay.clock.Now())
}

// Pod names can be reused. Test the UID in the same API request that writes the refusal.
func boundRefusalPatch(pod *corev1.Pod) (client.Patch, error) {
	ops := []jsonpatch.Operation{
		jsonpatch.NewOperation("test", "/metadata/uid", pod.UID),
		jsonpatch.NewOperation("test", "/metadata/resourceVersion", pod.ResourceVersion),
		jsonpatch.NewOperation("add", "/status/phase", pod.Status.Phase),
		jsonpatch.NewOperation("add", "/status/reason", pod.Status.Reason),
		jsonpatch.NewOperation("add", "/status/message", pod.Status.Message),
	}
	data, err := json.Marshal(ops)
	if err != nil {
		return nil, err
	}
	return client.RawPatch(types.JSONPatchType, data), nil
}
