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

func refusalReason(ev TimelineEvent) (string, error) {
	if ev.ID == "pod.evicted" {
		return evictedReason, nil
	}
	switch ev.Variant {
	case "OutOfResource":
		if ev.Args.Resource == "" {
			return "", fmt.Errorf("replay: %s needs the resource the node ran out of", ev.Key())
		}
		return outOfResourceReasonPrefix + ev.Args.Resource, nil
	case "NodeAffinity", evictedReason:
		if ev.ID != podRefusalStatus {
			return "", fmt.Errorf("replay: %s requires %s to report this reason", ev.Key(), podRefusalStatus)
		}
	case query.ReasonUnexpectedAdmissionError:
	default:
		return "", fmt.Errorf("replay: %s has no refusal reason %q", ev.ID, ev.Variant)
	}
	if ev.Args.Resource != "" {
		return "", fmt.Errorf("replay: %s names no resource", ev.Key())
	}
	return ev.Variant, nil
}

func applyRefusalStatus(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	return patchPodRefusal(ctx, d, ev, nil)
}

// The refusal event patches three status fields while the kubelet owns readiness and container reports.
// A complete kubelet report clears readiness and records the container outcome.
func patchPodRefusal(ctx context.Context, d *driver, ev TimelineEvent, containers func(*corev1.Pod)) (string, error) {
	ref, err := requirePod(ev)
	if err != nil {
		return "", err
	}
	reason, err := refusalReason(ev)
	if err != nil {
		return "", err
	}
	pod, err := d.getPod(ctx, d.podName(ref))
	if err != nil {
		return "", err
	}
	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("replay: %s: pod %s is not bound to a node", ev.ID, pod.Name)
	}
	if ev.Args.UID != "" && string(pod.UID) != ev.Args.UID {
		return "", fmt.Errorf("replay: %s: pod %s has UID %q, expected %q", ev.ID, pod.Name, pod.UID, ev.Args.UID)
	}
	patch := client.MergeFromWithOptions(pod.DeepCopy(), client.MergeFromWithOptimisticLock{})
	pod.Status.Phase, pod.Status.Reason, pod.Status.Message = corev1.PodFailed, reason, ev.Args.Message
	detail := "pod=" + pod.Name + " reason=" + reason
	if containers != nil {
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, d.clock.Now())
		setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, d.clock.Now())
		containers(pod)
	} else {
		patch, err = boundRefusalPatch(pod)
		if err != nil {
			return "", err
		}
		detail += fmt.Sprintf(" uid=%s message=%q", d.norm.uid(string(pod.UID)), ev.Args.Message)
	}
	err = d.staging(func() error { return d.cli.Status().Patch(ctx, pod, patch) })
	return detail, err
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
