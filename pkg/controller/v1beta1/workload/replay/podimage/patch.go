// Package podimage stages a write to one live pod in both replay drivers.
package podimage

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const Event = "pod.image"

// Validate accepts the image values the API server accepts on a pod update.
func Validate(variant, image string) error {
	switch {
	case variant != "":
		return fmt.Errorf("%s takes no variant", Event)
	case image == "":
		return fmt.Errorf("%s needs a nonempty runner image", Event)
	case image != strings.TrimSpace(image):
		return fmt.Errorf("%s: the runner image has leading or trailing whitespace", Event)
	}
	return nil
}

// Patch leaves the kubelet's status alone. A walk can supply the UID it
// observed so a restored image cannot land on a replacement with the same name.
func Patch(ctx context.Context, c client.Client, pod *corev1.Pod, runner, image, uid string) error {
	if err := Validate("", image); err != nil {
		return err
	}
	if pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
		return fmt.Errorf("%s: pod %s is terminating or terminal and cannot run the new image", Event, pod.Name)
	}
	if uid != "" && string(pod.UID) != uid {
		return fmt.Errorf("%s: pod %s has UID %q, expected %q", Event, pod.Name, pod.UID, uid)
	}
	for i := range pod.Spec.Containers {
		container := &pod.Spec.Containers[i]
		if container.Name != runner {
			continue
		}
		if container.Image == image {
			return nil
		}
		base := pod.DeepCopy()
		container.Image = image
		pod.Generation++
		return c.Patch(ctx, pod, client.StrategicMergeFrom(base, client.MergeFromWithOptimisticLock{}))
	}
	return fmt.Errorf("%s: pod %s has no runner container named %q", Event, pod.Name, runner)
}
